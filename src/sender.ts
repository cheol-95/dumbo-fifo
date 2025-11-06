import "dotenv/config";
import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import { randomUUID } from "crypto";
import { pathToFileURL } from "url";
import { createHash } from "crypto";
import { createInterface } from "readline/promises";
import { stdin as input, stdout as output } from "node:process";

// 환경 변수에서 필수 값들을 읽어옵니다.
const REGION = process.env.AWS_REGION ?? "ap-northeast-2"; // 기본 리전을 설정하거나 환경 변수로 주입하세요.
const QUEUE_URL = process.env.QUEUE_URL;

if (!QUEUE_URL) {
  throw new Error("환경 변수 QUEUE_URL 이 설정되지 않았습니다.");
}

// 단일 SQS 클라이언트를 애플리케이션 전역에서 재사용합니다.
const sqs = new SQSClient({ region: REGION });

/**
 * 주어진 JSON 객체를 SQS FIFO 큐에 전송합니다.
 * @param payload userId 필드를 반드시 포함한 임의의 JSON 객체
 */
export async function publishMessage(
  payload: Record<string, unknown>,
  dedupIdParam?: string
): Promise<void> {
  // userId 검증
  const userId = payload.userId;
  if (typeof userId !== "string" && typeof userId !== "number") {
    throw new Error("payload.userId 가 문자열 또는 숫자여야 합니다.");
  }
  const messageBody = JSON.stringify(payload);
  const dedupId = dedupIdParam ?? randomUUID();
  console.log("dedupId", dedupId);
  const command = new SendMessageCommand({
    QueueUrl: QUEUE_URL,
    MessageBody: messageBody,
    MessageGroupId: String(userId),
    MessageDeduplicationId: dedupId,
  });
  await sqs.send(command);
}

// 기존 CommonJS 전용 guard 제거 후 ESM 호환 guard 추가
const isDirectRun =
  import.meta.url ===
  (process.argv[1]?.startsWith("file://")
    ? process.argv[1]
    : pathToFileURL(process.argv[1] ?? "").href);

if (isDirectRun) {
  const rl = createInterface({ input, output });
  console.log("메시지 발송 CLI 시작 – 'userId message' 형식 입력, Ctrl+C 또는 빈 줄로 종료");
  try {
    // for-await 를 사용해 줄 단위로 지속적으로 읽기
    for await (const line of rl) {
      const trimmed = line.trim();
      if (!trimmed) break; // 빈 줄 → 종료

      const [userIdRaw, ...msgParts] = trimmed.split(" ");
      if (!userIdRaw || msgParts.length === 0) {
        console.error("형식 오류: 'userId message' 형식으로 입력하십시오.");
        continue;
      }
      const userId = userIdRaw.trim();
      const message = msgParts.join(" ").trim();
      const payload = { userId, message } as Record<string, unknown>;

      // const dedup = createHash("sha256")
      //   .update(`${userId}:${message}`)
      //   .digest("hex");

      try {
        await publishMessage(payload);
        console.log("전송 완료 →", payload);
      } catch (err) {
        console.error("전송 실패", err);
      }
      // 다음 입력 프롬프트
      rl.setPrompt("");
    }
  } finally {
    rl.close();
  }
}
