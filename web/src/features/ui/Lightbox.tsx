import { useEffect } from 'react'
import { ChevronLeft, ChevronRight, X } from 'lucide-react'
import type { MediaView } from '@/features/models'

interface Props {
  images: MediaView[]
  index: number
  onClose: () => void
  onIndexChange: (i: number) => void
}

/**
 * 大图预览（lightbox）：全屏遮罩 + 大图 + 多图切换。
 * 交互：点击遮罩/ESC/× 关闭；←→ 或箭头切换；打开时锁定 body 滚动。
 */
export default function Lightbox({ images, index, onClose, onIndexChange }: Props) {
  const current = images[index]
  const go = (delta: number) => onIndexChange((index + delta + images.length) % images.length)

  useEffect(() => {
    const prevOverflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onClose()
      if (e.key === 'ArrowLeft') onIndexChange((index - 1 + images.length) % images.length)
      if (e.key === 'ArrowRight') onIndexChange((index + 1) % images.length)
    }
    window.addEventListener('keydown', onKey)
    return () => {
      document.body.style.overflow = prevOverflow
      window.removeEventListener('keydown', onKey)
    }
  }, [index, images.length, onClose, onIndexChange])

  return (
    // fixed 全屏层（z-50 高于顶栏）；点击遮罩关闭，点击图片不冒泡到遮罩
    <div
      role="dialog"
      aria-modal="true"
      aria-label="大图预览"
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/88 backdrop-blur-sm"
      onClick={onClose}
    >
      <button
        type="button"
        aria-label="关闭预览"
        onClick={onClose}
        className="absolute top-4 right-4 grid size-10 place-items-center rounded-full bg-white/10 text-white transition-colors hover:bg-white/20"
      >
        <X className="size-5" />
      </button>
      <span className="absolute top-5 left-5 rounded-full bg-white/10 px-3 py-1 text-sm text-white">
        {index + 1} / {images.length}
      </span>

      {images.length > 1 ? (
        <button
          type="button"
          aria-label="上一张"
          onClick={(e) => {
            e.stopPropagation()
            go(-1)
          }}
          className="absolute left-4 grid size-11 place-items-center rounded-full bg-white/10 text-white transition-colors hover:bg-white/20"
        >
          <ChevronLeft className="size-6" />
        </button>
      ) : null}

      <img
        src={current?.url || undefined}
        alt={`大图 ${index + 1}`}
        className="max-h-[88vh] max-w-[92vw] object-contain"
        onClick={(e) => e.stopPropagation()}
      />

      {images.length > 1 ? (
        <button
          type="button"
          aria-label="下一张"
          onClick={(e) => {
            e.stopPropagation()
            go(1)
          }}
          className="absolute right-4 grid size-11 place-items-center rounded-full bg-white/10 text-white transition-colors hover:bg-white/20"
        >
          <ChevronRight className="size-6" />
        </button>
      ) : null}
    </div>
  )
}
