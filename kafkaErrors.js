const MAX_CAUSE_DEPTH = 5;

function withTopicGuide(err, { side, topic }) {
  if (!err || err.isTopicGuide) {
    return err;
  }

  let current = err;
  for (let depth = 0; current && depth < MAX_CAUSE_DEPTH; depth += 1) {
    if (current.type === 'TOPIC_AUTHORIZATION_FAILED') {
      const message =
        side === 'A'
          ? `A 토픽 "${topic}"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.`
          : `B 토픽 "${topic}"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.`;
      const guide = new Error(message, { cause: err });
      guide.isTopicGuide = true;
      return guide;
    }
    current = current.cause;
  }

  return err;
}

module.exports = { withTopicGuide };
