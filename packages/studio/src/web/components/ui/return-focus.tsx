import { useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from 'react';

/**
 * Records the element that had focus when a dialog opened. Rendered inside the dialog's content,
 * which mounts only while the dialog is open. The lazy `useState` read runs during render, before
 * an `autoFocus` field or Radix moves focus into the dialog; the layout effect then hands it to the
 * content wrapper, since writing a ref during render is not allowed.
 */
function CaptureOpener({ openerRef }: { readonly openerRef: RefObject<HTMLElement | null> }) {
  const [opener] = useState(() =>
    document.activeElement instanceof HTMLElement && document.activeElement !== document.body
      ? document.activeElement
      : null,
  );
  useLayoutEffect(() => {
    openerRef.current = opener;
  }, [opener, openerRef]);
  return null;
}

/**
 * Returns focus to the element that opened a dialog when it closes. Radix only returns focus to a
 * registered `Trigger`, so a dialog opened from a plain button or a keyboard shortcut would
 * otherwise leave focus on `<body>`. Render `captureOpener` inside the dialog content and pass
 * `onCloseAutoFocus` to it; the caller's own `onCloseAutoFocus` runs first and can still cancel.
 *
 * Focus that something else already moved after the dialog closed, such as a route change
 * focusing `<main>`, stays where it is. With no opener left to focus, Radix falls back to the
 * `Trigger`, if there is one.
 */
export function useReturnFocus(onCloseAutoFocus?: (event: Event) => void): {
  readonly captureOpener: ReactNode;
  readonly onCloseAutoFocus: (event: Event) => void;
} {
  const openerRef = useRef<HTMLElement | null>(null);
  return {
    captureOpener: <CaptureOpener openerRef={openerRef} />,
    onCloseAutoFocus: (event) => {
      const opener = openerRef.current;
      openerRef.current = null;
      onCloseAutoFocus?.(event);
      if (event.defaultPrevented) return;
      if (document.activeElement !== null && document.activeElement !== document.body) {
        event.preventDefault();
        return;
      }
      if (opener?.isConnected !== true) return;
      event.preventDefault();
      opener.focus();
    },
  };
}
