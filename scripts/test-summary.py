"""Prints test counts and line coverage per module from Gradle build output."""
import glob
import os
import sys
import xml.etree.ElementTree as ET

root = sys.argv[1] if len(sys.argv) > 1 else "."
for module in sorted(glob.glob(os.path.join(root, "velokv-*"))):
    files = glob.glob(os.path.join(module, "build", "test-results", "test", "*.xml"))
    if not files:
        continue
    tests = failures = skipped = 0
    seconds = 0.0
    for f in files:
        suite = ET.parse(f).getroot()
        tests += int(suite.get("tests", 0))
        failures += int(suite.get("failures", 0)) + int(suite.get("errors", 0))
        skipped += int(suite.get("skipped", 0))
        seconds += float(suite.get("time", 0))
    coverage = ""
    report = os.path.join(module, "build", "reports", "jacoco", "test", "jacocoTestReport.xml")
    if os.path.exists(report):
        for counter in ET.parse(report).getroot().findall("counter"):
            if counter.get("type") == "LINE":
                missed, covered = int(counter.get("missed")), int(counter.get("covered"))
                coverage = f"  line coverage {100.0 * covered / (missed + covered):.1f}%"
    name = os.path.basename(module)
    print(f"{name:20} tests={tests:4} failed={failures} skipped={skipped} time={seconds:6.1f}s{coverage}")
