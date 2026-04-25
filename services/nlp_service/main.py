import asyncio

from pydantic import ValidationError

from libs.shared.config import NlpSettings
from libs.shared.logging import get_logger
from libs.shared.messages import ExtractionRequest
from libs.shared.resilience import process_with_retry
from libs.shared.runtime import consumer_runtime

from services.nlp_service.handler import handle


TOPIC = "extraction-requests"
DLQ_TOPIC = "extraction-requests-dlq"


async def main() -> None:
    settings = NlpSettings()
    log = get_logger("nlp-service")

    async with consumer_runtime(
        settings,
        group_id="nlp-service",
        topics=[TOPIC],
        spawn_relay=True,
    ) as rt:
        log.info("nlp-service started", group_instance_id=settings.group_instance_id)

        while not rt.stopping.is_set():
            kmsg = await rt.consumer.poll(1.0)
            if kmsg is None:
                continue
            if kmsg.error():
                log.warning("kafka error", error=str(kmsg.error()))
                continue
            try:
                msg = ExtractionRequest.model_validate_json(kmsg.value())
            except ValidationError as e:
                log.error("schema validation failed; sending to DLQ", error=str(e))
                await rt.producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
                await rt.consumer.commit(message=kmsg)
                continue

            async def _try_handle(msg=msg, kmsg=kmsg) -> bool:
                await handle(msg, rt.session_factory, rt.producer)
                await rt.consumer.commit(message=kmsg)
                return True

            async def _dlq_and_commit(kmsg=kmsg) -> None:
                await rt.producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
                await rt.consumer.commit(message=kmsg)

            await process_with_retry(
                process=_try_handle,
                on_dlq=_dlq_and_commit,
                max_attempts=settings.max_handler_attempts,
                label="extraction handler",
            )


if __name__ == "__main__":
    asyncio.run(main())
