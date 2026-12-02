"""The worker sleeps for the sync interval but runs the next cycle at once when asked (after an upload)."""
import threading
from types import SimpleNamespace

from llm_memedescriber.main import App


def make_app(cycles):
    app = App(SimpleNamespace(google_genai_model="m", sync_max_records=None, max_generation_attempts=3),
              SimpleNamespace(), genai_client=object(), engine=None, interval_seconds=3600)
    cycle_done = threading.Event()

    def fake_cycle():
        cycles.append(1)
        cycle_done.set()
        return {"added": 0, "removed": 0, "unfilled": 0}
    app.sync_and_process = fake_cycle
    return app, cycle_done


def test_request_sync_runs_the_next_cycle_without_waiting_for_the_interval():
    cycles = []
    app, cycle_done = make_app(cycles)
    app.start()
    try:
        assert cycle_done.wait(5)  # the first cycle runs at once
        cycle_done.clear()

        app.request_sync()

        assert cycle_done.wait(5) and len(cycles) == 2
    finally:
        app.stop()


def test_stop_ends_a_sleeping_worker_promptly():
    cycles = []
    app, cycle_done = make_app(cycles)
    app.start()
    assert cycle_done.wait(5)

    app.stop()

    assert not app.worker_thread.is_alive()
    assert len(cycles) == 1


def test_without_a_request_the_worker_keeps_to_its_interval():
    cycles = []
    app, cycle_done = make_app(cycles)
    app.start()
    try:
        assert cycle_done.wait(5)
        assert not threading.Event().wait(0.3) and len(cycles) == 1
    finally:
        app.stop()
