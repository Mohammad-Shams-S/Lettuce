import logging
import socket

import uvicorn

from lettuce.common.config import get_settings

logger = logging.getLogger(__name__)


def _bind(family: int, host: str, port: int) -> socket.socket:
    s = socket.socket(family, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if family == socket.AF_INET6:
        s.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
    s.bind((host, port))
    s.setblocking(False)
    s.listen(2048)
    return s


def main() -> None:
    settings = get_settings()
    port = settings.api_port

    sockets = [_bind(socket.AF_INET, "0.0.0.0", port)]
    try:
        sockets.append(_bind(socket.AF_INET6, "::", port))
    except OSError as exc:
        logger.warning("IPv6 bind on port %s failed (%s); IPv4 only", port, exc)

    config = uvicorn.Config(
        "lettuce.api.app:app",
        host="0.0.0.0",
        port=port,
        log_level=settings.log_level.lower(),
    )
    uvicorn.Server(config).run(sockets=sockets)


if __name__ == "__main__":
    main()
