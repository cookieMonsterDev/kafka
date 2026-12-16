import { describe, expect, it } from 'vitest';
import { StudioUsageError, parseStudioArgs, usageText } from './args';

describe('parseStudioArgs', () => {
  it('defaults to no port/host/browser override and read-only off', () => {
    expect(parseStudioArgs([])).toEqual({ readOnly: false, help: false, version: false });
  });

  it('parses --port', () => {
    expect(parseStudioArgs(['--port', '5757'])).toMatchObject({ port: 5757 });
    expect(parseStudioArgs(['-p', '6000'])).toMatchObject({ port: 6000 });
  });

  it('rejects a non-numeric or out-of-range --port', () => {
    expect(() => parseStudioArgs(['--port', 'abc'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--port', '0'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--port', '99999'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--port', '80.5'])).toThrow(StudioUsageError);
  });

  it('parses --host', () => {
    expect(parseStudioArgs(['--host', '0.0.0.0'])).toMatchObject({ host: '0.0.0.0' });
  });

  it('parses --browser', () => {
    expect(parseStudioArgs(['--browser', 'firefox'])).toMatchObject({ browser: 'firefox' });
  });

  it('treats --no-browser as --browser none', () => {
    expect(parseStudioArgs(['--no-browser'])).toMatchObject({ browser: 'none' });
  });

  it('lets an explicit --browser win when both are given', () => {
    expect(parseStudioArgs(['--no-browser', '--browser', 'firefox'])).toMatchObject({ browser: 'firefox' });
  });

  it('parses --read-only, --help, --version', () => {
    expect(parseStudioArgs(['--read-only'])).toMatchObject({ readOnly: true });
    expect(parseStudioArgs(['--help'])).toMatchObject({ help: true });
    expect(parseStudioArgs(['-h'])).toMatchObject({ help: true });
    expect(parseStudioArgs(['--version'])).toMatchObject({ version: true });
    expect(parseStudioArgs(['-v'])).toMatchObject({ version: true });
  });

  it('rejects an unknown flag', () => {
    expect(() => parseStudioArgs(['--bogus'])).toThrow(StudioUsageError);
  });

  it('rejects a positional argument', () => {
    expect(() => parseStudioArgs(['extra'])).toThrow(StudioUsageError);
  });

  it('parses hosting flags (--public-url, --base-path, --auth, --user-header, --token-file)', () => {
    expect(
      parseStudioArgs([
        '--public-url',
        'https://kafka.example.com/kafka/',
        '--public-url',
        'http://localhost:15790/kafka/',
        '--base-path',
        '/kafka/',
        '--auth',
        'proxy',
        '--user-header',
        'X-Forwarded-User',
      ]),
    ).toMatchObject({
      publicUrls: ['https://kafka.example.com/kafka/', 'http://localhost:15790/kafka/'],
      basePath: '/kafka',
      auth: 'proxy',
      userHeader: 'X-Forwarded-User',
    });
    expect(parseStudioArgs(['--token-file', '/run/secrets/token'])).toMatchObject({
      tokenFile: '/run/secrets/token',
    });
  });

  it('rejects invalid or conflicting hosting flags', () => {
    expect(() => parseStudioArgs(['--public-url', 'not-a-url'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--base-path', 'kafka'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--auth', 'basic'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--auth', 'proxy', '--token-file', '/tmp/tok'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--auth', 'token', '--user-header', 'X-User'])).toThrow(StudioUsageError);
    expect(() => parseStudioArgs(['--token-file', '   '])).toThrow(StudioUsageError);
  });
});

describe('usageText', () => {
  it('documents every flag', () => {
    const text = usageText();
    for (const flag of [
      '--port',
      '--host',
      '--public-url',
      '--base-path',
      '--auth',
      '--user-header',
      '--token-file',
      '--browser',
      '--no-browser',
      '--read-only',
      '--help',
      '--version',
    ]) {
      expect(text).toContain(flag);
    }
  });
});

describe('headless scenario flags', () => {
  it('accepts a scenario file and configured profile', () => {
    expect(parseStudioArgs(['--scenario', 'flow.json', '--profile', 'staging'])).toMatchObject({
      scenario: 'flow.json',
      profile: 'staging',
    });
  });
  it('rejects a standalone profile and read-only scenario execution', () => {
    expect(() => parseStudioArgs(['--profile', 'production'])).toThrow('--profile requires --scenario');
    expect(() => parseStudioArgs(['--scenario', 'flow.json', '--read-only'])).toThrow('cannot run with --read-only');
  });
});
