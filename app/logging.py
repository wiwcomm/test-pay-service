import logging
import sys


def setup_logging(level: str = "INFO") -> None:
    """Configure root logging once per process."""
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        stream=sys.stdout,
        force=True,
    )
    for noisy_logger in ("aiormq", "aio_pika", "asyncio"):
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)
