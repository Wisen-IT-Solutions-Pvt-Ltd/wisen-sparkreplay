"""The AI assistant needs explicit opt-in; this example uses the offline echo provider (nothing is sent)."""

from _common import OUT

from wisen_sparkreplay import SparkReplay
from wisen_sparkreplay.providers.base import EchoProvider

replay = SparkReplay(repository=OUT / "01", create=False, config={"ai": {"enabled": True}})
assistant = replay.assistant(
    authorize=True, provider=EchoProvider(answer='{"summary": "offline echo", "key_points": ["no model was called"]}')
)
print(assistant.preview_payload("Explain the run", {"step": "filter('active = true')"}).user[:300])
print(assistant.explain_run("run_001").text())
