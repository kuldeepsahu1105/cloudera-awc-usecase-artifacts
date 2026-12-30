import {
  cloneElement,
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import type { HTMLAttributes, ReactElement } from "react";
import { createPortal } from "react-dom";

export function Tooltip({
  children,
  content,
  side = "bottom",
}: {
  children: ReactElement<HTMLAttributes<Element>>;
  content: string;
  side?: "bottom" | "right";
}) {
  const id = useId();
  const [anchor, setAnchor] = useState<DOMRect | null>(null);
  const [position, setPosition] = useState({ left: 8, top: 8 });
  const bubble = useRef<HTMLSpanElement>(null);
  const trigger = useRef<Element | null>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const cancelClose = () => {
    if (timer.current) clearTimeout(timer.current);
  };
  const show = (element: Element) => {
    cancelClose();
    trigger.current = element;
    setAnchor(element.getBoundingClientRect());
  };
  const closeSoon = () => {
    cancelClose();
    timer.current = setTimeout(() => setAnchor(null), 150);
  };
  useEffect(
    () => () => {
      if (timer.current) clearTimeout(timer.current);
    },
    [],
  );
  useEffect(() => {
    if (!anchor) return;
    const dismiss = () => setAnchor(null);
    const scroll = () => {
      const element = trigger.current;
      if (element && element.contains(document.activeElement))
        setAnchor(element.getBoundingClientRect());
      else dismiss();
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key === "Escape") dismiss();
    };
    window.addEventListener("keydown", escape);
    window.addEventListener("resize", dismiss);
    window.addEventListener("scroll", scroll, true);
    return () => {
      window.removeEventListener("keydown", escape);
      window.removeEventListener("resize", dismiss);
      window.removeEventListener("scroll", scroll, true);
    };
  }, [anchor]);
  useLayoutEffect(() => {
    if (!anchor || !bubble.current) return;
    const bounds = bubble.current.getBoundingClientRect();
    const rightFits =
      side === "right" && anchor.right + bounds.width + 16 <= window.innerWidth;
    const left = rightFits
      ? anchor.right + 8
      : anchor.left + (anchor.width - bounds.width) / 2;
    let top = rightFits
      ? anchor.top + (anchor.height - bounds.height) / 2
      : anchor.bottom + 8;
    if (top + bounds.height > window.innerHeight - 8)
      top = anchor.top - bounds.height - 8;
    setPosition({
      left: Math.max(8, Math.min(left, window.innerWidth - bounds.width - 8)),
      top: Math.max(8, Math.min(top, window.innerHeight - bounds.height - 8)),
    });
  }, [anchor, content, side]);
  return (
    <>
      {cloneElement(children, {
        "aria-describedby": [children.props["aria-describedby"], id]
          .filter(Boolean)
          .join(" "),
        onMouseEnter: (event) => {
          children.props.onMouseEnter?.(event);
          show(event.currentTarget);
        },
        onMouseLeave: (event) => {
          children.props.onMouseLeave?.(event);
          closeSoon();
        },
        onFocus: (event) => {
          children.props.onFocus?.(event);
          show(event.currentTarget);
        },
        onBlur: (event) => {
          children.props.onBlur?.(event);
          closeSoon();
        },
        onPointerDown: (event) => {
          children.props.onPointerDown?.(event);
          if (event.pointerType === "touch") show(event.currentTarget);
        },
      })}
      {createPortal(
        <span
          id={id}
          role="tooltip"
          ref={bubble}
          className="axon-tooltip"
          hidden={!anchor}
          style={position}
          onMouseEnter={cancelClose}
          onMouseLeave={closeSoon}
        >
          {content}
        </span>,
        document.body,
      )}
    </>
  );
}
