import "dotenv/config";
import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import { randomUUID } from "crypto";
import { pathToFileURL } from "url";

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
export async function publishMessage(payload: Record<string, unknown>): Promise<void> {
  // userId 검증
  const userId = payload.userId;
  if (typeof userId !== "string" && typeof userId !== "number") {
    throw new Error("payload.userId 가 문자열 또는 숫자여야 합니다.");
  }

  const messageBody = JSON.stringify(payload);

  // FIFO 큐 필수 파라미터 설정
  const command = new SendMessageCommand({
    QueueUrl: QUEUE_URL,
    MessageBody: messageBody,
    MessageGroupId: String(userId), // 동일 userId 별로 메시지가 순차 처리됩니다.
    MessageDeduplicationId: randomUUID(), // 중복 전송 방지용 UUID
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
  const [, , raw] = process.argv;
  if (!raw) {
    console.error("사용법: npm run start -- '{\"userId\":\"123\"}'");
    process.exit(1);
  }

  let payload: Record<string, unknown>;
  try {
    payload = JSON.parse(raw);
  } catch {
    console.error("올바른 JSON 문자열을 입력하세요.");
    process.exit(1);
  }

  publishMessage(payload)
    .then(() => console.log("메시지 전송 완료"))
    .catch((err) => {
      console.error("메시지 전송 실패", err);
      process.exit(1);
    });
}
