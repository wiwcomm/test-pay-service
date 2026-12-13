import asyncio
import logging

import httpx

from app.config import Settings
from app.schemas import WebhookPayload

logger = logging.getLogger(__name__)


class WebhookDeliveryError(RuntimeError):
    """The webhook could not be delivered after all retry attempts."""


class WebhookSender:
    """Sends webhook notifications with exponential backoff retries."""

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None) -> None:
        self._settings = settings
        self._client = client

    async def send(self, *, url: str, payload: WebhookPayload) -> None:
        if self._client is not None:
            await self._send_with_client(self._client, url=url, payload=payload)
            return

        async with httpx.AsyncClient() as client:
            await self._send_with_client(client, url=url, payload=payload)

    async def _send_with_client(
        self,
        client: httpx.AsyncClient,
        *,
        url: str,
        payload: WebhookPayload,
    ) -> None:
        body = payload.model_dump(mode="json")
        headers = {"X-Webhook-Event-Id": str(payload.event_id)}
        max_attempts = self._settings.webhook_max_attempts
        delay = self._settings.webhook_backoff_seconds
        last_error = "unknown error"

        for attempt in range(1, max_attempts + 1):
            try:
                response = await client.post(
                    url,
                    json=body,
                    headers=headers,
                    timeout=self._settings.webhook_timeout_seconds,
                )
            except httpx.HTTPError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            else:
                if 200 <= response.status_code < 300:
                    logger.info(
                        "Webhook delivered for payment %s (event %s, attempt %d/%d)",
                        payload.payment_id,
                        payload.event_id,
                        attempt,
                        max_attempts,
                    )
                    return
                last_error = f"HTTP {response.status_code}"

            logger.warning(
                "Webhook attempt %d/%d failed for payment %s: %s",
                attempt,
                max_attempts,
                payload.payment_id,
                last_error,
            )
            if attempt < max_attempts:
                await asyncio.sleep(delay)
                delay *= 2

        msg = (
            f"Webhook delivery failed after {max_attempts} attempts "
            f"for payment {payload.payment_id}: {last_error}"
        )
        raise WebhookDeliveryError(msg)
