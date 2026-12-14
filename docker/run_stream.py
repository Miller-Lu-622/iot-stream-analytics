"""spark-submit entry point (keeps the package importable as ``iot_pipeline``)."""
from iot_pipeline.stream_job import main

if __name__ == "__main__":
    main()
