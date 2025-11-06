import "dotenv/config";
import {
  SQSClient,
  ReceiveMessageCommand,
  DeleteMessageCommand,
  Message,
  ChangeMessageVisibilityCommand,
} from "@aws-sdk/client-sqs";
import { pathToFileURL } from "url";
import { createInterface } from "readline/promises";
import { stdin as input, stdout as output } from "node:process";

// 환경 변수에서 필수 값들을 읽어옵니다.
const REGION = process.env.AWS_REGION ?? "ap-northeast-2";
const QUEUE_URL = process.env.QUEUE_URL;

if (!QUEUE_URL) {
  throw new Error("환경 변수 QUEUE_URL 이 설정되지 않았습니다.");
}

// 단일 SQS 클라이언트를 애플리케이션 전역에서 재사용합니다.
const sqs = new SQSClient({ region: REGION });

/**
 * 단일 메시지를 처리한 뒤 삭제합니다.
 * @param msg 수신된 SQS 메시지 객체
 * @param handler 실제 비즈니스 로직을 수행하는 함수
 */
async function processAndDelete(
  msg: Message,
  handler: (payload: Record<string, unknown>, raw: Message) => Promise<void>
): Promise<void> {
  const body = msg.Body ?? "";
  let payload: Record<string, unknown>;
  try {
    payload = JSON.parse(body);
  } catch (err) {
    console.error("메시지 파싱 실패", err, "원본:", body);
    return; // 삭제하지 않고 가시성 타임아웃 만료 후 재시도하도록 둡니다.
  }

  try {
    await handler(payload, msg);
  } catch (err) {
    console.error("핸들러 로직 중 오류", err);

    // 재시도 지연 로직: 1번째 3s, 2번째 6s, 3번째 이상 9s
    if (msg.ReceiptHandle) {
      const receiveCntStr = msg.Attributes?.ApproximateReceiveCount ?? "1";
      const receiveCnt = Number(receiveCntStr);
      const delaySec = receiveCnt === 1 ? 5 : receiveCnt * 3; // 1→5, 2→6, 3+→9
      // 5 -> 6 -> 9 -> 12 -> 15 -> 18
      try {
        await sqs.send(
          new ChangeMessageVisibilityCommand({
            QueueUrl: QUEUE_URL,
            ReceiptHandle: msg.ReceiptHandle,
            VisibilityTimeout: delaySec,
          })
        );
        console.log(`재시도 지연 설정: ${delaySec}s (시도 ${receiveCnt}회차)`);
      } catch (visErr) {
        console.error("ChangeMessageVisibility 실패", visErr);
      }
    }

    return; // 삭제하지 않고 재시도하도록 둡니다.
  }

  // 처리가 성공적으로 끝나면 메시지를 삭제합니다.
  if (msg.ReceiptHandle) {
    await sqs.send(
      new DeleteMessageCommand({
        QueueUrl: QUEUE_URL,
        ReceiptHandle: msg.ReceiptHandle,
      })
    );
  }
}

/**
 * 사용자 상호작용을 통해 메시지를 처리합니다.
 * @param payload 수신된 메시지의 페이로드
 * @param raw 수신된 메시지의 원본 객체
 */
async function interactiveHandler(payload: Record<string, unknown>, raw: Message) {
  const timeKR = new Intl.DateTimeFormat("ko-KR", {
    timeZone: "Asia/Seoul",
    minute: "2-digit",
    second: "2-digit",
  }).format(new Date());
  console.log(`\n[${timeKR}] 수신 메시지:`, payload);
  console.log("메타데이터 → MessageId:%s | GroupId:%s | DedupId:%s", raw.MessageId, raw.Attributes?.MessageGroupId, raw.Attributes?.MessageDeduplicationId);
  const rl = createInterface({ input, output });
  let answer: string;
  try {
    answer = await rl.question("1=성공, 2=실패 입력: ");
  } finally {
    rl.close();
  }
  if (answer.trim() !== "1") {
    throw new Error("사용자 실패 선택");
  }
}

/**
 * SQS FIFO 큐를 폴링하여 메시지를 지속적으로 처리합니다.
 * @param handler 각 메시지에 대해 호출될 사용자 정의 처리 함수
 */
export async function pollQueue(handler = interactiveHandler): Promise<never> {
  console.log("SQS 워커 시작 – 큐:", QUEUE_URL);
  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      const { Messages } = await sqs.send(
        new ReceiveMessageCommand({
          QueueUrl: QUEUE_URL,
          MaxNumberOfMessages: 1,
          WaitTimeSeconds: 20, // Long polling
          VisibilityTimeout: 5,
          AttributeNames: ["All"], // ApproximateReceiveCount 읽기 위해
        })
      );

      if (!Messages || Messages.length === 0) {
        continue; // 폴링 재시작
      }

      // 각 메시지를 순차적으로 처리합니다 (FIFO 특성 보존)
      for (const msg of Messages) {
        await processAndDelete(msg, handler);
      }
    } catch (err) {
      console.error("SQS 폴링 오류", err);
      // 간단한 백오프 후 재시도
      await new Promise((res) => setTimeout(res, 5000));
    }
  }
}

// ESM 호환 직접 실행 판별
const isDirectRun =
  import.meta.url ===
  (process.argv[1]?.startsWith("file://")
    ? process.argv[1]
    : pathToFileURL(process.argv[1] ?? "").href);

if (isDirectRun) {
  pollQueue().catch((err) => {
    console.error("워커 종료", err);
    process.exit(1);
  });
}
