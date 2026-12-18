const dragThreshold = 6

type Point = Pick<PointerEvent, 'pointerId' | 'clientX' | 'clientY'>

export function createSidebarToggleGesture(open: () => void) {
  let origin: Point | undefined
  let suppressClick = false

  function start(event: Point & Pick<PointerEvent, 'currentTarget' | 'button' | 'isPrimary'>) {
    if (!event.isPrimary || event.button !== 0)
      return
    const { pointerId, clientX, clientY } = event
    origin = { pointerId, clientX, clientY }
    suppressClick = false
    // 浏览器在 pointerup 或 pointercancel 时自动释放捕获。
    const button = event.currentTarget as HTMLButtonElement | null
    button?.setPointerCapture?.(pointerId)
  }

  function move(event: Point) {
    if (origin?.pointerId !== event.pointerId)
      return
    suppressClick ||= Math.hypot(event.clientX - origin.clientX, event.clientY - origin.clientY) > dragThreshold
  }

  function end(event: Point) {
    if (origin?.pointerId !== event.pointerId)
      return
    move(event)
    origin = undefined
  }

  function cancel(event: Pick<PointerEvent, 'pointerId'>) {
    if (origin?.pointerId !== event.pointerId)
      return
    origin = undefined
    suppressClick = true
  }

  function click(event: Pick<MouseEvent, 'detail'>) {
    // 在 pointerup 打开会让 iOS 随后合成的 click 命中新遮罩，立即关闭菜单。
    // 键盘和辅助技术触发的 click 没有对应的手势。
    if (event.detail === 0 || (!origin && !suppressClick))
      open()
  }

  return { start, move, end, cancel, click }
}
