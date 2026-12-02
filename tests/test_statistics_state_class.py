"""Readings that must keep Home Assistant long-term statistics."""

from pathlib import Path
import unittest

import yaml

REPOSITORY = Path(__file__).resolve().parents[1] / "custom_components/ehs_sentinel/data/nasa_repository.yml"

MEASUREMENTS = {
    "NASA_INDOOR_WATER_OUT_TEMP": "0x4238",
    "NASA_INDOOR_WATER_IN_TEMP": "0x4236",
    "NASA_INDOOR_DHW_CURRENT_TEMP": "0x4237",
    "NASA_OUTDOOR_OUT_TEMP": "0x8204",
    "NASA_OUTDOOR_COMP1_RUN_HZ": "0x8238",
    # Derived from 0x4426 (generated heat, last minute) in W.
    "NASA_EHSSENTINEL_HEAT_OUTPUT": "0x9999",
}


class StatisticsStateClassTest(unittest.TestCase):
    def test_measurement_readings_keep_statistics(self):
        repository = yaml.safe_load(REPOSITORY.read_text(encoding="utf-8"))
        for name, address in MEASUREMENTS.items():
            with self.subTest(name=name):
                entry = repository[name]
                self.assertEqual(entry["address"], address)
                self.assertEqual(entry["hass_opts"]["default_platform"], "sensor")
                self.assertEqual(entry["hass_opts"].get("state_class"), "measurement")


if __name__ == "__main__":
    unittest.main()
