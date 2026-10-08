#!/usr/bin/env python3
"""
CLI entrypoint to run the Predictive Remedial Autoscaler / Provisioner.
Usage:
  python run_provisioner.py          # Continuous loop
  python run_provisioner.py --once   # Single evaluation tick
"""

import sys
from src.orchestration.provisioner import RemedialProvisioner

if __name__ == "__main__":
    prov = RemedialProvisioner()
    if len(sys.argv) > 1 and sys.argv[1] == "--once":
        prov.evaluate_and_scale()
    else:
        prov.start_loop()
