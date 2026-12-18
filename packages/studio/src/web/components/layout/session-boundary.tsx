import { useEffect, useId, useRef, useState, useSyncExternalStore, type FormEvent, type ReactNode } from 'react';
import { bootstrapSession, getSessionSnapshot, signInWithToken, subscribeToSession } from '../../lib/auth';
import { Button } from '../ui/button';

export function SessionBoundary({ children }: { readonly children: ReactNode }) {
  const session = useSyncExternalStore(subscribeToSession, getSessionSnapshot);
  const [tokenInput, setTokenInput] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const inputId = useId();
  const errorId = useId();
  const inputRef = useRef<HTMLInputElement>(null);
  const headingRef = useRef<HTMLHeadingElement>(null);

  useEffect(() => {
    void bootstrapSession();
  }, []);

  const isOriginRejected = session.errorCode === 'forbidden_origin';
  const isProxyMode = session.authMode === 'proxy';

  useEffect(() => {
    if (session.status !== 'unauthenticated') return;
    if (!isOriginRejected && !isProxyMode && inputRef.current !== null) {
      inputRef.current.focus();
    } else {
      headingRef.current?.focus();
    }
  }, [session.status, isOriginRejected, isProxyMode]);

  if (session.status === 'checking') {
    return (
      <main id="main-content" className="flex min-h-dvh items-center justify-center p-6">
        <p role="status" className="text-sm text-muted-foreground">
          Checking session…
        </p>
      </main>
    );
  }
  if (session.status === 'authenticated') return children;

  async function handleSubmit(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    setSubmitting(true);
    setError(null);
    const result = await signInWithToken(tokenInput);
    setSubmitting(false);
    if (result.ok) {
      setTokenInput('');
      return;
    }
    setError(result.message ?? 'Invalid session token.');
  }

  if (isOriginRejected) {
    return (
      <main id="main-content" className="flex min-h-dvh items-center justify-center p-6">
        <section className="w-full max-w-lg rounded-xl border border-border bg-card p-6">
          <h1 ref={headingRef} tabIndex={-1} className="text-xl font-semibold outline-none">
            Origin or host not allowed
          </h1>
          <p role="alert" className="mt-3 text-sm text-destructive">
            {session.errorMessage ?? 'The Studio server rejected this request origin or Host header.'}
          </p>
          <p className="mt-3 text-sm text-muted-foreground">
            Pass this browser URL to Studio with <code>--public-url</code> (or <code>KAFKA_STUDIO_PUBLIC_URL</code>) and
            make sure any reverse proxy preserves the <code>Host</code> and <code>Origin</code> headers.
          </p>
        </section>
      </main>
    );
  }

  if (isProxyMode) {
    return (
      <main id="main-content" className="flex min-h-dvh items-center justify-center p-6">
        <section className="w-full max-w-lg rounded-xl border border-border bg-card p-6">
          <h1 ref={headingRef} tabIndex={-1} className="text-xl font-semibold outline-none">
            Session expired
          </h1>
          <p className="mt-3 text-sm text-muted-foreground">
            Your upstream authentication session expired or could not be verified. Reload the page to sign in again
            through your reverse proxy.
          </p>
          <div className="mt-4">
            <Button type="button" onClick={() => window.location.reload()}>
              Reload page
            </Button>
          </div>
        </section>
      </main>
    );
  }

  const displayedError = error ?? session.errorMessage;

  return (
    <main id="main-content" className="flex min-h-dvh items-center justify-center p-6">
      <section className="w-full max-w-lg rounded-xl border border-border bg-card p-6">
        <h1 ref={headingRef} tabIndex={-1} className="text-xl font-semibold outline-none">
          Sign in to Kafka Studio
        </h1>
        <p className="mt-3 text-sm text-muted-foreground">
          This browser has no active session cookie for this Studio instance.
        </p>
        <form onSubmit={(event) => void handleSubmit(event)} className="mt-4 space-y-3">
          <div>
            <label htmlFor={inputId} className="block text-sm font-medium">
              Session token
            </label>
            <input
              ref={inputRef}
              id={inputId}
              type="password"
              autoComplete="current-password"
              aria-invalid={displayedError !== null}
              aria-describedby={displayedError !== null ? errorId : undefined}
              value={tokenInput}
              onChange={(event) => setTokenInput(event.target.value)}
              placeholder="Paste the configured session token"
              className="mt-1.5 w-full rounded-md border border-input bg-background px-3 py-2 text-base text-foreground focus-visible:border-ring focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring md:text-sm"
            />
          </div>
          {displayedError !== null && (
            <p id={errorId} role="alert" className="text-sm text-destructive">
              {displayedError}
            </p>
          )}
          <Button type="submit" disabled={submitting}>
            {submitting ? 'Signing in…' : 'Sign in'}
          </Button>
        </form>
        <ol className="mt-5 list-decimal space-y-2 border-t border-border pt-4 pl-5 text-sm text-muted-foreground">
          <li>
            For a local session, open the full URL printed in your terminal (including <code>#token=…</code>).
          </li>
          <li>
            For a hosted session, enter the token from your secret store or open the URL with <code>#token=…</code>.
          </li>
          <li>Once signed in, an HttpOnly session cookie keeps reloads and new tabs working.</li>
        </ol>
      </section>
    </main>
  );
}
