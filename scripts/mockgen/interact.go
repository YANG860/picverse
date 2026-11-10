// 互动数据注入：用 mock 用户互相 Follow，并对已发布帖子点赞/收藏/评论/楼中楼，
// 为热榜（热度分）、推荐流（打散/去重）、搜索（Meili）制造有分布的真实样本。
// 互动均为幂等接口，失败记录上下文并继续，不中断整体灌注。
package main

import (
	"context"
	"fmt"
	"math/rand"

	"connectrpc.com/connect"

	bffv1 "rednote/gen/go/bff/v1"
)

// interactConfig 互动规模参数
type interactConfig struct {
	Follows    int // 每用户随机关注数
	Likes      int // 每帖随机点赞用户数
	Favourites int // 每帖随机收藏用户数
	Comments   int // 每帖一级评论数
	Replies    int // 每帖楼中楼回复数
}

type interactStats struct {
	Follows    int
	Likes      int
	Favourites int
	Comments   int
	Replies    int
	Errors     int
}

// pickUsers 随机抽 n 个不重复用户（互动接口幂等，重复抽样不增计数，必须去重）；
// n 超池时全量返回
func pickUsers(rng *rand.Rand, sessions []*bffSession, n int) []*bffSession {
	if n > len(sessions) {
		n = len(sessions)
	}
	out := make([]*bffSession, 0, n)
	for _, i := range rng.Perm(len(sessions))[:n] {
		out = append(out, sessions[i])
	}
	return out
}

// runFollows 关注关系注入（必须在发帖前执行）：fanout 在发布时把帖子推进
// 当时已有粉丝的收件箱（handlePublishFanout），先关注后发帖，关注流才有内容。
// 关注接口幂等，重跑不产生重复关系。
func runFollows(ctx context.Context, rng *rand.Rand, cfg interactConfig, sessions []*bffSession) interactStats {
	var st interactStats
	for _, s := range sessions {
		followed := 0
		for attempt := 0; attempt < cfg.Follows*3 && followed < cfg.Follows; attempt++ {
			t := sessions[rng.Intn(len(sessions))]
			if t.uid == s.uid {
				continue
			}
			resp, err := s.client.Follow(ctx, withBearer(connect.NewRequest(
				&bffv1.FollowRequest{TargetUid: t.uid}), s.token))
			if err != nil {
				st.Errors++
				fmt.Printf("警告: %s 关注 %s RPC 失败: %v\n", s.email, t.uid, err)
				continue
			}
			if resp.Msg.GetFail() {
				st.Errors++
				fmt.Printf("警告: %s 关注 %s 业务失败: code=%d msg=%s\n", s.email, t.uid, resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg())
				continue
			}
			followed++
			st.Follows++
		}
	}
	return st
}

// runPostInteractions 帖子互动注入（点赞/收藏/评论/楼中楼）；
// 互动均为幂等接口，失败记录上下文并继续，不中断整体灌注。
func runPostInteractions(ctx context.Context, rng *rand.Rand, cfg interactConfig, sessions []*bffSession, postIDs []string) interactStats {
	var st interactStats

	for _, postID := range postIDs {
		for _, u := range pickUsers(rng, sessions, cfg.Likes) {
			resp, err := u.client.LikePost(ctx, withBearer(connect.NewRequest(
				&bffv1.LikePostRequest{PostId: postID}), u.token))
			if err != nil {
				st.Errors++
				fmt.Printf("警告: %s 点赞帖 %s RPC 失败: %v\n", u.email, postID, err)
				continue
			}
			if resp.Msg.GetFail() {
				st.Errors++
				fmt.Printf("警告: %s 点赞帖 %s 业务失败: code=%d msg=%s\n", u.email, postID, resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg())
				continue
			}
			st.Likes++
		}

		for _, u := range pickUsers(rng, sessions, cfg.Favourites) {
			resp, err := u.client.FavouritePost(ctx, withBearer(connect.NewRequest(
				&bffv1.FavouritePostRequest{PostId: postID}), u.token))
			if err != nil {
				st.Errors++
				fmt.Printf("警告: %s 收藏帖 %s RPC 失败: %v\n", u.email, postID, err)
				continue
			}
			if resp.Msg.GetFail() {
				st.Errors++
				fmt.Printf("警告: %s 收藏帖 %s 业务失败: code=%d msg=%s\n", u.email, postID, resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg())
				continue
			}
			st.Favourites++
		}

		// 一级评论（记录 comment_id 供楼中楼回复）
		rootIDs := make([]string, 0, cfg.Comments)
		for _, u := range pickUsers(rng, sessions, cfg.Comments) {
			resp, err := u.client.AddComment(ctx, withBearer(connect.NewRequest(
				&bffv1.AddCommentRequest{PostId: postID, Content: randComment(rng)}), u.token))
			if err != nil {
				st.Errors++
				fmt.Printf("警告: %s 评论帖 %s RPC 失败: %v\n", u.email, postID, err)
				continue
			}
			if resp.Msg.GetFail() {
				st.Errors++
				fmt.Printf("警告: %s 评论帖 %s 业务失败: code=%d msg=%s\n", u.email, postID, resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg())
				continue
			}
			st.Comments++
			if id := resp.Msg.GetComment().GetCommentId(); id != "" {
				rootIDs = append(rootIDs, id)
			}
		}

		// 楼中楼：挂到随机楼层
		for _, u := range pickUsers(rng, sessions, cfg.Replies) {
			if len(rootIDs) == 0 {
				break
			}
			root := rootIDs[rng.Intn(len(rootIDs))]
			resp, err := u.client.ReplyComment(ctx, withBearer(connect.NewRequest(
				&bffv1.ReplyCommentRequest{PostId: postID, ParentId: root, Content: randReply(rng)}), u.token))
			if err != nil {
				st.Errors++
				fmt.Printf("警告: %s 回复帖 %s 楼 %s RPC 失败: %v\n", u.email, postID, root, err)
				continue
			}
			if resp.Msg.GetFail() {
				st.Errors++
				fmt.Printf("警告: %s 回复帖 %s 楼 %s 业务失败: code=%d msg=%s\n", u.email, postID, root, resp.Msg.GetErr().GetCode(), resp.Msg.GetErr().GetMsg())
				continue
			}
			st.Replies++
		}
	}

	return st
}
