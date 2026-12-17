import uvicorn

from lettuce.common.config import get_settings


def main() -> None:
    settings = get_settings()
    uvicorn.run(
        "lettuce.api.app:app",
        host=settings.api_host,
        port=settings.api_port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
