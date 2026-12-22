"""Controlled demo analyzers. These are not part of the PR's registry."""

import hashlib
import time
from dataclasses import dataclass

from app.workers.analyzer_stub import AnalyzerContext, AnalyzerResult


@dataclass
class DemoAnalyzer:
    name: str
    behavior: str
    delay: float

    @property
    def timeout(self) -> float:
        return 20.0

    def skip_reason(self, context: AnalyzerContext) -> str | None:
        return None

    def run(self, context: AnalyzerContext) -> AnalyzerResult:
        print(f"DEMO analyzer {self.name}: started", flush=True)
        time.sleep(self.delay)
        if self.behavior == "fail":
            print(f"DEMO analyzer {self.name}: raising intentional error", flush=True)
            raise RuntimeError("Intentional demo failure")
        data = context.image_path.read_bytes()
        if self.behavior == "size":
            result = AnalyzerResult(
                "found",
                f"Image size: {len(data)} bytes.",
                meta={"size_bytes": len(data)},
            )
        else:
            result = AnalyzerResult(
                "found",
                "SHA-256 computed.",
                meta={"sha256": hashlib.sha256(data).hexdigest()},
            )
        print(f"DEMO analyzer {self.name}: finished", flush=True)
        return result


def load_demo_registry(delay: float = 1.5):
    return AnalyzerContext, (
        DemoAnalyzer("file_size", "size", delay),
        DemoAnalyzer("intentional_failure", "fail", delay),
        DemoAnalyzer("sha256_check", "hash", delay),
    )
