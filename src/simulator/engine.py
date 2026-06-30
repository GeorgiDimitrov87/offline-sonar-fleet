"""Simulator engine managing concurrent sonar device simulations.

The SimulatorEngine orchestrates 1–100 concurrent DeviceSimulation tasks
using asyncio. Each device emits sonar frames at its configured ping rate
(±10% tolerance) using asyncio.sleep for rate limiting.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field

from src.simulator.config import (
    ConfigurationError,
    SimulatorConfig,
    SonarType,
    validate_config,
    validate_device_count,
)
from src.simulator.ping_generator import create_ping_generator, FLSPingGenerator, MSISPingGenerator
from src.telemetry.serialization import SonarFrame


@dataclass
class DeviceSimulation:
    """Single device simulation loop.

    Generates sonar frames at the configured ping rate using the appropriate
    ping generator (MSIS or FLS). Rate limiting is achieved via asyncio.sleep
    with the interval derived from the configured ping_rate_hz.

    Attributes:
        config: The simulator configuration for this device.
    """

    config: SimulatorConfig
    _task: asyncio.Task | None = field(default=None, init=False, repr=False)
    _running: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        validate_config(self.config)

    @property
    def is_running(self) -> bool:
        """Whether this device simulation is currently running."""
        return self._running

    async def run(self, on_frame: Callable[[SonarFrame], None] | None = None) -> None:
        """Run the device simulation loop, generating frames at the configured rate.

        For MSIS devices, generates angular_steps pings per frame (one full rotation).
        For FLS devices, generates one frame per ping cycle.

        The loop sleeps for 1/ping_rate_hz seconds between pings to achieve
        the target rate within ±10% tolerance.

        Args:
            on_frame: Optional callback invoked with each completed SonarFrame.
        """
        self._running = True
        generator = create_ping_generator(self.config)
        interval = 1.0 / self.config.ping_rate_hz

        try:
            while self._running:
                if isinstance(generator, MSISPingGenerator):
                    # MSIS: generate one ping per step, assemble after full rotation
                    frame = generator.generate_full_rotation()
                    if on_frame is not None:
                        on_frame(frame)
                    # Sleep for the number of pings in the rotation
                    # Each ping takes 1/ping_rate_hz seconds
                    # After generating all pings in a rotation, sleep for
                    # angular_steps * interval to maintain the ping rate
                    await asyncio.sleep(self.config.angular_steps * interval)
                else:
                    # FLS: one frame per ping cycle
                    assert isinstance(generator, FLSPingGenerator)
                    frame = generator.ping()
                    if on_frame is not None:
                        on_frame(frame)
                    await asyncio.sleep(interval)
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False

    def stop(self) -> None:
        """Signal this simulation to stop."""
        self._running = False
        if self._task is not None and not self._task.done():
            self._task.cancel()


class SimulatorEngine:
    """Manages concurrent simulated sonar devices.

    Orchestrates 1–100 DeviceSimulation instances running as asyncio tasks.
    Each device emits frames at its configured ping rate. The engine validates
    all configurations and device count before starting.

    Attributes:
        configs: List of simulator configurations, one per device.
    """

    def __init__(
        self,
        configs: list[SimulatorConfig],
        on_frame: Callable[[SonarFrame], None] | None = None,
    ) -> None:
        """Initialize the simulator engine.

        Args:
            configs: List of device configurations (1–100 devices).
            on_frame: Optional callback invoked for each generated SonarFrame.
                This allows downstream consumers (e.g., MQTT publisher) to
                receive frames without tight coupling.

        Raises:
            ConfigurationError: If device_count is outside 1–100 or any
                individual config is invalid.
        """
        validate_device_count(len(configs))
        for config in configs:
            validate_config(config)

        self._configs = configs
        self._on_frame = on_frame
        self._devices: list[DeviceSimulation] = []
        self._tasks: list[asyncio.Task] = []
        self._running = False

    @property
    def is_running(self) -> bool:
        """Whether the engine is currently running."""
        return self._running

    async def start(self) -> None:
        """Start all configured device simulations.

        Creates a DeviceSimulation for each config and launches them as
        concurrent asyncio tasks.

        Raises:
            RuntimeError: If the engine is already running.
        """
        if self._running:
            raise RuntimeError("SimulatorEngine is already running")

        self._running = True
        self._devices = [DeviceSimulation(config=config) for config in self._configs]
        self._tasks = []

        for device in self._devices:
            task = asyncio.create_task(device.run(on_frame=self._on_frame))
            device._task = task
            self._tasks.append(task)

    async def stop(self) -> None:
        """Gracefully stop all simulations.

        Cancels all device tasks and waits for them to complete.
        """
        if not self._running:
            return

        self._running = False

        for device in self._devices:
            device.stop()

        # Wait for all tasks to complete (they should exit via CancelledError)
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        self._tasks = []
        self._devices = []

    def get_device_count(self) -> int:
        """Return number of active simulated devices.

        Returns:
            The number of device simulations currently managed by the engine.
        """
        return len(self._devices)
