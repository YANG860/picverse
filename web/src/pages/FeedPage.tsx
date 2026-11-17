import { useMemo, useState } from 'react'
import AppHeader from '@/components/layout/AppHeader'
import FeedTabs from '@/features/feed/FeedTabs'
import MasonryFeed from '@/features/feed/MasonryFeed'
import type { FeedTab } from '@/features/models'
import { useInfiniteFeed, useMyInteraction, useToggleLike } from '@/api/hooks'
import { describeError } from '@/api/errors'

/** 真实信息流：推荐/热门/关注三 tab，游标分页 + 稳定瀑布流 */
export default function FeedPage() {
  const [tab, setTab] = useState<FeedTab>('recommend')
  const { data, isLoading, isError, error, fetchNextPage, hasNextPage, isFetchingNextPage } = useInfiniteFeed(tab)
  // 互动态预取集合本地判态 + 卡片直接点赞（乐观缓存回填）
  const { data: interaction } = useMyInteraction()
  const toggleLike = useToggleLike()

  const posts = useMemo(() => {
    const all = data?.pages.flatMap((p) => p.posts) ?? []
    // 关注流读侧过滤（前端口径）：取关后对方帖子即时消失——收件箱残留不清理、后端不动，
    // 以预取关注集合为唯一真相源；集合未就绪时不过滤（避免闪空）
    return tab === 'following' ? all.filter((p) => interaction?.following.has(p.author.uid) ?? true) : all
  }, [data, tab, interaction])

  return (
    <div className="min-h-svh bg-muted/30">
      <AppHeader />
      <main className="mx-auto w-full max-w-7xl px-4 py-6">
        <FeedTabs active={tab} onChange={setTab} />
        {isError ? (
          <div className="flex flex-col items-center gap-2 py-24 text-muted-foreground">
            <p className="text-sm text-destructive">{describeError(error)}</p>
            <button type="button" className="text-sm text-primary underline-offset-4 hover:underline" onClick={() => window.location.reload()}>
              重试
            </button>
          </div>
        ) : (
          <div className="pt-6">
            <MasonryFeed
              posts={posts}
              hasMore={Boolean(hasNextPage)}
              loading={isLoading || isFetchingNextPage}
              onLoadMore={() => void fetchNextPage()}
              cardBasePath="/post/"
              isLiked={(pid) => interaction?.liked.has(pid) ?? false}
              onToggleLike={(pid) => toggleLike.mutate(pid)}
            />
          </div>
        )}
      </main>
    </div>
  )
}
