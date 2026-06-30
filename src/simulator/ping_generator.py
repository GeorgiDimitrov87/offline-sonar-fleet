"""Ping generator and frame assembler for MSIS and FLS sonar simulation.

Generates synthetic sonar pings and assembles them into complete SonarFrames.
- MSIS: one ping per angular step, assembles a full frame after N steps (360° rotation)
- FLS: one complete frame per acquisition cycle (handled by FLS generator)

Each beam's intensity array is generated synthetically using NumPy.
"""

from __future__ import annotations

from datetime import datetime, timezone

import numpy as np

from src.simulator.config import SimulatorConfig, SonarType as ConfigSonarType
from src.telemetry.serialization import SonarFrame, SonarType


# Number of intensity samples per beam (range resolution)
DEFAULT_SAMPLES_PER_BEAM = 128


class MSISPingGenerator:
    """Generates MSIS pings one angular step at a time and assembles complete frames.

    MSIS (Mechanical Scanning Imaging Sonar) rotates a single transducer through
    discrete angular steps to build a 2D polar image. Each ping produces one beam.
    After all angular steps complete a full 360° rotation, a complete SonarFrame
    is assembled.

    Attributes:
        config: The simulator configuration for this MSIS device.
        samples_per_beam: Number of intensity samples per beam.
    """

    def __init__(
        self,
        config: SimulatorConfig,
        samples_per_beam: int = DEFAULT_SAMPLES_PER_BEAM,
        rng_seed: int | None = None,
    ) -> None:
        """Initialize the MSIS ping generator.

        Args:
            config: Simulator configuration (must be MSIS sonar_type).
            samples_per_beam: Number of intensity samples per beam.
            rng_seed: Optional seed for reproducible beam generation.
        """
        self._config = config
        self._samples_per_beam = samples_per_beam
        self._rng = np.random.default_rng(rng_seed)
        self._beam_buffer: list[list[float]] = []
        self._current_step = 0

    @property
    def config(self) -> SimulatorConfig:
        """The simulator configuration for this device."""
        return self._config

    @property
    def samples_per_beam(self) -> int:
        """Number of intensity samples per beam."""
        return self._samples_per_beam

    @property
    def current_step(self) -> int:
        """Current angular step index (0-based)."""
        return self._current_step

    @property
    def angular_steps(self) -> int:
        """Total angular steps for a full rotation."""
        return self._config.angular_steps

    @property
    def is_rotation_complete(self) -> bool:
        """Whether enough pings have been collected for a full frame."""
        return self._current_step >= self._config.angular_steps

    def generate_ping(self) -> list[float]:
        """Generate a single MSIS ping (one beam's intensity array).

        Produces a synthetic beam intensity array using NumPy. The intensities
        simulate sonar returns with a base noise floor and occasional stronger
        returns (simulating targets at various ranges).

        Returns:
            A list of float intensity values for this beam.
        """
        # Generate synthetic intensity: noise floor + range-dependent attenuation
        # Base noise between 0.0 and 0.2
        noise = self._rng.uniform(0.0, 0.2, size=self._samples_per_beam)

        # Range-dependent signal decay (stronger returns closer to sonar)
        range_factor = np.linspace(1.0, 0.1, self._samples_per_beam)

        # Occasional targets (random peaks)
        targets = self._rng.uniform(0.0, 1.0, size=self._samples_per_beam)
        target_mask = self._rng.random(self._samples_per_beam) > 0.9
        targets *= target_mask

        # Combine and scale by gain
        intensities = (noise + targets * range_factor) * self._config.gain
        # Clamp to [0.0, 1.0]
        intensities = np.clip(intensities, 0.0, 1.0)

        return intensities.tolist()

    def add_ping(self) -> list[float]:
        """Generate and buffer a single ping for the current angular step.

        Advances the angular step counter after buffering.

        Returns:
            The generated beam intensity array.
        """
        beam = self.generate_ping()
        self._beam_buffer.append(beam)
        self._current_step += 1
        return beam

    def assemble_frame(self) -> SonarFrame:
        """Assemble a complete SonarFrame from all buffered pings.

        Should be called after a full rotation (angular_steps pings have been
        collected). Resets the internal buffer for the next rotation.

        Returns:
            A complete SonarFrame with all beams and metadata.

        Raises:
            ValueError: If the rotation is not yet complete (fewer than
                angular_steps pings have been collected).
        """
        if self._current_step < self._config.angular_steps:
            raise ValueError(
                f"Rotation incomplete: {self._current_step}/{self._config.angular_steps} "
                f"steps collected"
            )

        frame = SonarFrame(
            device_id=self._config.device_id,
            timestamp_utc=datetime.now(timezone.utc),
            range_m=self._config.range_m,
            gain=self._config.gain,
            beam_count=self._config.angular_steps,
            sonar_type=SonarType.MSIS,
            beam_intensities=list(self._beam_buffer),
        )

        # Reset for next rotation
        self._beam_buffer = []
        self._current_step = 0

        return frame

    def generate_full_rotation(self) -> SonarFrame:
        """Generate all pings for a full rotation and assemble the frame.

        Convenience method that generates N pings (one per angular step)
        and returns the assembled frame.

        Returns:
            A complete SonarFrame for one full MSIS rotation.
        """
        for _ in range(self._config.angular_steps):
            self.add_ping()
        return self.assemble_frame()


class FLSPingGenerator:
    """Generates FLS frames — one complete SonarFrame per acquisition cycle.

    FLS (Forward Looking Sonar) uses a fixed multi-beam array that captures
    all beams simultaneously in a single ping cycle. Each call to ping()
    produces a complete SonarFrame containing the configured number of beams.

    Attributes:
        config: The simulator configuration for this FLS device.
        samples_per_beam: Number of intensity samples per beam.
    """

    def __init__(
        self,
        config: SimulatorConfig,
        samples_per_beam: int = DEFAULT_SAMPLES_PER_BEAM,
        rng_seed: int | None = None,
    ) -> None:
        """Initialize the FLS ping generator.

        Args:
            config: Simulator configuration (must be FLS sonar_type).
            samples_per_beam: Number of intensity samples per beam.
            rng_seed: Optional seed for reproducible beam generation.
        """
        self._config = config
        self._samples_per_beam = samples_per_beam
        self._rng = np.random.default_rng(rng_seed)

    @property
    def config(self) -> SimulatorConfig:
        """The simulator configuration for this device."""
        return self._config

    @property
    def samples_per_beam(self) -> int:
        """Number of intensity samples per beam."""
        return self._samples_per_beam

    @property
    def beam_count(self) -> int:
        """Number of beams per frame (from config)."""
        return self._config.beam_count

    def _generate_beam(self) -> list[float]:
        """Generate a single beam's intensity array.

        Produces a synthetic beam intensity array using NumPy. Simulates
        range-dependent signal decay with additive noise and occasional
        target returns.

        Returns:
            A list of float intensity values for one beam.
        """
        # Base noise floor
        noise = self._rng.uniform(0.0, 0.2, size=self._samples_per_beam)

        # Range-dependent signal decay (stronger returns closer to sonar)
        range_factor = np.linspace(1.0, 0.1, self._samples_per_beam)

        # Occasional targets (random peaks)
        targets = self._rng.uniform(0.0, 1.0, size=self._samples_per_beam)
        target_mask = self._rng.random(self._samples_per_beam) > 0.9
        targets *= target_mask

        # Combine and scale by gain
        intensities = (noise + targets * range_factor) * self._config.gain
        # Clamp to [0.0, 1.0]
        intensities = np.clip(intensities, 0.0, 1.0)

        return intensities.tolist()

    def ping(self) -> SonarFrame:
        """Generate one complete FLS frame.

        Produces a SonarFrame containing beam_count beams, all captured
        simultaneously in a single acquisition cycle. Each beam contains
        samples_per_beam intensity values representing range bins.

        Returns:
            A complete SonarFrame with beam_count beams and full metadata.
        """
        beam_intensities = [self._generate_beam() for _ in range(self._config.beam_count)]

        return SonarFrame(
            device_id=self._config.device_id,
            timestamp_utc=datetime.now(timezone.utc),
            range_m=self._config.range_m,
            gain=self._config.gain,
            beam_count=self._config.beam_count,
            sonar_type=SonarType.FLS,
            beam_intensities=beam_intensities,
        )


def create_ping_generator(
    config: SimulatorConfig,
    samples_per_beam: int = DEFAULT_SAMPLES_PER_BEAM,
    rng_seed: int | None = None,
) -> MSISPingGenerator | FLSPingGenerator:
    """Factory function to create the appropriate ping generator for a config.

    Args:
        config: Simulator configuration.
        samples_per_beam: Number of intensity samples per beam.
        rng_seed: Optional seed for reproducible beam generation.

    Returns:
        An MSISPingGenerator for MSIS devices or FLSPingGenerator for FLS devices.
    """
    if config.sonar_type == ConfigSonarType.MSIS:
        return MSISPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=rng_seed)
    return FLSPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=rng_seed)
