import logging

import uvicorn

from lettuce.common.config import get_settings
from lettuce.common.logging import configure_logging


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)

    logger = logging.getLogger(__name__)
    logger.info("starting api on 0.0.0.0:8000")

    uvicorn.run(
        "lettuce.api.app:app",
        host="0.0.0.0",
        port=8000,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()
