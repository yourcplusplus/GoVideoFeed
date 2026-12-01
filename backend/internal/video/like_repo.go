package video

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

type LikeRepository struct {
	db *gorm.DB
}

func NewLikeRepository(db *gorm.DB) *LikeRepository {
	return &LikeRepository{db: db}
}

func (r *LikeRepository) Like(ctx context.Context, like *Like) error {
	return r.db.WithContext(ctx).Create(like).Error
}

func (r *LikeRepository) Unlike(ctx context.Context, like *Like) error {
	return r.db.WithContext(ctx).
		Where("video_id = ? AND account_id = ?", like.VideoID, like.AccountID).
		Delete(&Like{}).Error
}

func (r *LikeRepository) LikeIgnoreDuplicate(ctx context.Context, like *Like) (created bool, err error) {
	if like == nil || like.VideoID == 0 || like.AccountID == 0 {
		return false, nil
	}
	err = r.db.WithContext(ctx).Create(like).Error
	if err == nil {
		return true, nil
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
		return false, nil
	}
	return false, err
}

func (r *LikeRepository) DeleteByVideoAndAccount(ctx context.Context, videoID, accountID uint) (deleted bool, err error) {
	if videoID == 0 || accountID == 0 {
		return false, nil
	}
	res := r.db.WithContext(ctx).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Delete(&Like{})
	return res.RowsAffected > 0, res.Error
}

// ApplyLike 在同一事务里插入 like 并更新 likes_count/popularity。
// 唯一键冲突视为已处理（重复投递），不再改计数。
func (r *LikeRepository) ApplyLike(ctx context.Context, like *Like) (created bool, err error) {
	if like == nil || like.VideoID == 0 || like.AccountID == 0 {
		return false, nil
	}
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(like).Error; err != nil {
			if isDupKey(err) {
				return nil
			}
			return err
		}
		created = true
		if err := tx.Model(&Video{}).Where("id = ?", like.VideoID).
			UpdateColumn("likes_count", gorm.Expr("GREATEST(likes_count + 1, 0)")).Error; err != nil {
			return err
		}
		return tx.Model(&Video{}).Where("id = ?", like.VideoID).
			UpdateColumn("popularity", gorm.Expr("GREATEST(popularity + 1, 0)")).Error
	})
	return created, err
}

// ApplyLikesBatch 批量插入 like，并在同一事务里按视频聚合更新计数。
// 10k 积压时逐事件提交的 fsync 成本太高（实测 ~9ms/commit），批处理把
// 50 条事件合并成一次提交。重复 pair 会被预查询过滤，唯一索引兜底。
func (r *LikeRepository) ApplyLikesBatch(ctx context.Context, likes []*Like) (created int, err error) {
	if len(likes) == 0 {
		return 0, nil
	}

	seen := make(map[[2]uint]bool, len(likes))
	uniq := make([]*Like, 0, len(likes))
	for _, like := range likes {
		if like == nil || like.VideoID == 0 || like.AccountID == 0 {
			continue
		}
		key := [2]uint{like.VideoID, like.AccountID}
		if seen[key] {
			continue
		}
		seen[key] = true
		uniq = append(uniq, like)
	}
	if len(uniq) == 0 {
		return 0, nil
	}

	conds := make([]string, 0, len(uniq))
	args := make([]any, 0, len(uniq)*2)
	for _, like := range uniq {
		conds = append(conds, "(video_id = ? AND account_id = ?)")
		args = append(args, like.VideoID, like.AccountID)
	}
	var existing []Like
	if err := r.db.WithContext(ctx).Model(&Like{}).
		Select("video_id, account_id").
		Where(strings.Join(conds, " OR "), args...).
		Find(&existing).Error; err != nil {
		return 0, err
	}
	existingSet := make(map[[2]uint]bool, len(existing))
	for _, like := range existing {
		existingSet[[2]uint{like.VideoID, like.AccountID}] = true
	}

	fresh := make([]*Like, 0, len(uniq))
	deltas := make(map[uint]int64, len(uniq))
	for _, like := range uniq {
		key := [2]uint{like.VideoID, like.AccountID}
		if existingSet[key] {
			continue
		}
		existingSet[key] = true
		fresh = append(fresh, like)
		deltas[like.VideoID]++
	}
	if len(fresh) == 0 {
		return 0, nil
	}

	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.CreateInBatches(fresh, len(fresh)).Error; err != nil {
			return err
		}
		ids := make([]uint, 0, len(deltas))
		var cases strings.Builder
		cases.WriteString("CASE id")
		for id, delta := range deltas {
			ids = append(ids, id)
			fmt.Fprintf(&cases, " WHEN %d THEN %d", id, delta)
		}
		cases.WriteString(" ELSE 0 END")
		caseExpr := cases.String()
		return tx.Model(&Video{}).Where("id IN ?", ids).UpdateColumns(map[string]any{
			"likes_count": gorm.Expr("GREATEST(likes_count + (" + caseExpr + "), 0)"),
			"popularity":  gorm.Expr("GREATEST(popularity + (" + caseExpr + "), 0)"),
		}).Error
	})
	if err != nil {
		return 0, err
	}
	return len(fresh), nil
}

// ApplyUnlike 在同一事务里删除 like 并回退计数；重复删除是无操作。
func (r *LikeRepository) ApplyUnlike(ctx context.Context, videoID, accountID uint) (deleted bool, err error) {
	if videoID == 0 || accountID == 0 {
		return false, nil
	}
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Where("video_id = ? AND account_id = ?", videoID, accountID).Delete(&Like{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		deleted = true
		if err := tx.Model(&Video{}).Where("id = ?", videoID).
			UpdateColumn("likes_count", gorm.Expr("GREATEST(likes_count - 1, 0)")).Error; err != nil {
			return err
		}
		return tx.Model(&Video{}).Where("id = ?", videoID).
			UpdateColumn("popularity", gorm.Expr("GREATEST(popularity - 1, 0)")).Error
	})
	return deleted, err
}

func (r *LikeRepository) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
	var count int64
	err := r.db.WithContext(ctx).Model(&Like{}).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Count(&count).Error
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *LikeRepository) BatchGetLiked(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]bool, error) {
	likeMap := make(map[uint]bool)
	if len(videoIDs) == 0 {
		return likeMap, nil
	}
	if accountID == 0 {
		return likeMap, nil
	}
	var likes []Like
	err := r.db.WithContext(ctx).Model(&Like{}).
		Where("video_id IN ? AND account_id = ?", videoIDs, accountID).
		Find(&likes).Error
	if err != nil {
		return nil, err
	}
	for _, like := range likes {
		likeMap[like.VideoID] = true
	}
	return likeMap, nil
}

func (r *LikeRepository) ListLikedVideos(ctx context.Context, accountID uint) ([]Video, error) {
	var videos []Video
	if accountID == 0 {
		return videos, nil
	}
	err := r.db.WithContext(ctx).
		Model(&Video{}).
		Joins("JOIN likes ON likes.video_id = videos.id").
		Where("likes.account_id = ?", accountID).
		Order("likes.created_at desc").
		Limit(200).
		Find(&videos).Error
	if err != nil {
		return nil, err
	}
	return videos, nil
}
