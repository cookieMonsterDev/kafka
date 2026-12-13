import { useEffect, type RefObject } from 'react';
import { useRouter } from '@tanstack/react-router';

/**
 * Moves focus to `main` after a navigation, so the next Tab starts in the new page instead of
 * wherever the old page left focus, and a screen reader lands in the new content. It waits for
 * `onRendered` rather than reacting to `location`, which updates before a lazy page has replaced
 * the old one; by then a link the old page held has unmounted. Skipped for the first page, so
 * loading the app does not steal focus, and when focus is still inside `main`, such as in the
 * terminal, which stays mounted across pages.
 */
export function useFocusMainOnNavigation(mainRef: RefObject<HTMLElement | null>): void {
  const router = useRouter();

  useEffect(() => {
    let renderedPathname = router.state.location.pathname;
    return router.subscribe('onRendered', ({ toLocation }) => {
      if (toLocation.pathname === renderedPathname) return;
      renderedPathname = toLocation.pathname;
      const main = mainRef.current;
      if (main === null || main.contains(document.activeElement)) return;
      main.focus({ preventScroll: true });
    });
  }, [router, mainRef]);
}
