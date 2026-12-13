import asyncio
import logging
import random
import uuid

logger = logging.getLogger(__name__)


class GatewayEmulator:
    """Emulates an external payment gateway.

    Sleeps for a random delay in the configured range and returns True
    (success) with the configured probability.
    """

    def __init__(
        self,
        *,
        delay_min_seconds: float,
        delay_max_seconds: float,
        success_rate: float,
        rng: random.Random | None = None,
    ) -> None:
        self._delay_min = delay_min_seconds
        self._delay_max = delay_max_seconds
        self._success_rate = success_rate
        self._rng = rng or random.Random()  # noqa: S311 - emulation, not security

    async def charge(self, payment_id: uuid.UUID) -> bool:
        delay = self._rng.uniform(self._delay_min, self._delay_max)
        logger.info("Emulating gateway processing for payment %s (%.2fs)", payment_id, delay)
        await asyncio.sleep(delay)
        success = self._rng.random() < self._success_rate
        logger.info(
            "Gateway emulation result for payment %s: %s",
            payment_id,
            "success" if success else "failure",
        )
        return success
