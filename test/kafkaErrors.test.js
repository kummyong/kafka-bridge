const { withTopicGuide } = require('../kafkaErrors');

describe('withTopicGuide', () => {
  test('wraps TOPIC_AUTHORIZATION_FAILED for side A with guide flag and cause', () => {
    const rawError = Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    const wrapped = withTopicGuide(rawError, { side: 'A', topic: 'orders' });

    expect(wrapped).toBeInstanceOf(Error);
    expect(wrapped.message).toBe(
      'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.'
    );
    expect(wrapped.cause).toBe(rawError);
    expect(wrapped.isTopicGuide).toBe(true);
  });

  test('wraps TOPIC_AUTHORIZATION_FAILED for side B with guide flag and cause', () => {
    const rawError = Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    const wrapped = withTopicGuide(rawError, { side: 'B', topic: 'events' });

    expect(wrapped).toBeInstanceOf(Error);
    expect(wrapped.message).toBe(
      'B 토픽 "events"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );
    expect(wrapped.cause).toBe(rawError);
    expect(wrapped.isTopicGuide).toBe(true);
  });

  test('follows cause chain up to 5 steps', () => {
    const depth5 = new Error('l1', {
      cause: new Error('l2', {
        cause: new Error('l3', {
          cause: new Error('l4', {
            cause: Object.assign(new Error('l5'), { type: 'TOPIC_AUTHORIZATION_FAILED' }),
          }),
        }),
      }),
    });
    const depth6 = new Error('l0', { cause: depth5 });

    const wrapped = withTopicGuide(depth5, { side: 'A', topic: 'orders' });
    expect(wrapped.isTopicGuide).toBe(true);
    expect(wrapped.cause).toBe(depth5);

    expect(withTopicGuide(depth6, { side: 'A', topic: 'orders' })).toBe(depth6);
  });

  test('returns the same error when isTopicGuide is already true', () => {
    const guide = withTopicGuide(
      Object.assign(new Error('denied'), { type: 'TOPIC_AUTHORIZATION_FAILED' }),
      { side: 'A', topic: 'orders' }
    );
    expect(withTopicGuide(guide, { side: 'B', topic: 'other' })).toBe(guide);
  });

  test('returns the same error for non-authorization errors', () => {
    const rawError = Object.assign(new Error('boom'), { type: 'UNKNOWN_ERROR' });
    expect(withTopicGuide(rawError, { side: 'A', topic: 'orders' })).toBe(rawError);
  });

  test('returns null or undefined without throwing', () => {
    expect(withTopicGuide(null, { side: 'A', topic: 'orders' })).toBeNull();
    expect(withTopicGuide(undefined, { side: 'A', topic: 'orders' })).toBeUndefined();
  });
});
