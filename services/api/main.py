from workflow_platform.config import get_settings

from app import create_app


def main() -> None:
    import uvicorn

    settings = get_settings()
    app = create_app(settings=settings)
    uvicorn.run(app, host=settings.api_host, port=settings.api_port)


if __name__ == "__main__":
    main()
