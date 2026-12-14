import { describe, expect, it, vi } from 'vitest';
import { StudioUsageError } from '../args';
import { readStudioEnv, readStudioSection } from './studio-config';

describe('readStudioSection', () => {
  it('returns an empty object when there is no "studio" section', () => {
    expect(readStudioSection(null)).toEqual({});
    expect(readStudioSection({})).toEqual({});
  });

  it('reads every known key', () => {
    const config = readStudioSection({
      studio: {
        port: 5757,
        host: '0.0.0.0',
        openBrowser: false,
        readOnly: true,
        maxTail: 500,
        publicUrl: ['https://kafka.example.com/kafka/'],
        basePath: '/kafka/',
        auth: 'proxy',
        userHeader: 'X-Forwarded-User',
      },
    });
    expect(config).toEqual({
      port: 5757,
      host: '0.0.0.0',
      openBrowser: false,
      readOnly: true,
      maxTail: 500,
      publicUrl: ['https://kafka.example.com/kafka/'],
      basePath: '/kafka',
      auth: 'proxy',
      userHeader: 'X-Forwarded-User',
    });
  });

  it('accepts a single string for studio.publicUrl', () => {
    const config = readStudioSection({ studio: { publicUrl: 'https://kafka.example.com' } });
    expect(config).toEqual({ publicUrl: ['https://kafka.example.com'] });
  });

  it('warns and ignores an unknown key', () => {
    const warn = vi.fn();
    const config = readStudioSection({ studio: { bogus: true } }, warn);
    expect(config).toEqual({});
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('unknown "studio.bogus"'));
  });

  it('warns and ignores a malformed "studio" section', () => {
    const warn = vi.fn();
    expect(readStudioSection({ studio: 'nope' }, warn)).toEqual({});
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('must be an object'));
  });

  it.each([
    ['port', 0],
    ['port', 70_000],
    ['port', 'nope'],
    ['publicUrl', 'not-a-url'],
    ['basePath', 'no-leading-slash'],
    ['auth', 'basic'],
    ['userHeader', 'bad header'],
  ])('warns and ignores an invalid %s value %j', (key, value) => {
    const warn = vi.fn();
    const config = readStudioSection({ studio: { [key]: value } }, warn);
    expect(config).toEqual({});
    expect(warn).toHaveBeenCalledOnce();
  });

  it('warns and ignores a non-positive maxTail', () => {
    const warn = vi.fn();
    expect(readStudioSection({ studio: { maxTail: 0 } }, warn)).toEqual({});
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('"studio.maxTail"'));
  });

  it('warns and ignores a non-boolean readOnly', () => {
    const warn = vi.fn();
    expect(readStudioSection({ studio: { readOnly: 'yes' } }, warn)).toEqual({});
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('"studio.readOnly"'));
  });

  it('does nothing when warn is omitted', () => {
    expect(readStudioSection({ studio: { bogus: true } })).toEqual({});
  });
});

describe('readStudioEnv', () => {
  it('returns an empty object when no KAFKA_STUDIO_* variables are set', () => {
    expect(readStudioEnv({})).toEqual({});
  });

  it('parses all supported KAFKA_STUDIO_* variables', () => {
    expect(
      readStudioEnv({
        KAFKA_STUDIO_HOST: '0.0.0.0',
        KAFKA_STUDIO_PORT: '5757',
        KAFKA_STUDIO_READ_ONLY: 'true',
        KAFKA_STUDIO_PUBLIC_URL: 'https://kafka.example.com/kafka/, http://localhost:15790/kafka/',
        KAFKA_STUDIO_BASE_PATH: '/kafka/',
        KAFKA_STUDIO_AUTH: 'proxy',
        KAFKA_STUDIO_USER_HEADER: 'X-Forwarded-User',
        KAFKA_STUDIO_TOKEN: 'my-secret-token-value',
        KAFKA_STUDIO_TOKEN_FILE: '/run/secrets/studio-token',
      }),
    ).toEqual({
      host: '0.0.0.0',
      port: 5757,
      readOnly: true,
      publicUrls: ['https://kafka.example.com/kafka/', 'http://localhost:15790/kafka/'],
      basePath: '/kafka',
      auth: 'proxy',
      userHeader: 'X-Forwarded-User',
      token: 'my-secret-token-value',
      tokenFile: '/run/secrets/studio-token',
    });
  });

  it('throws StudioUsageError on invalid env var values', () => {
    expect(() => readStudioEnv({ KAFKA_STUDIO_PORT: 'abc' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_READ_ONLY: 'maybe' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_PUBLIC_URL: 'ftp://bad' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_BASE_PATH: '../bad' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_AUTH: 'ldap' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_USER_HEADER: 'bad header' })).toThrow(StudioUsageError);
    expect(() => readStudioEnv({ KAFKA_STUDIO_TOKEN: 'bad\ntoken' })).toThrow(StudioUsageError);
  });
});
