"""Prints failing test cases with the start of their stack traces."""
import glob
import sys
import xml.etree.ElementTree as ET

root = sys.argv[1] if len(sys.argv) > 1 else "."
for f in glob.glob(f"{root}/velokv-*/build/test-results/test/*.xml"):
    for tc in ET.parse(f).getroot().iter("testcase"):
        for fl in list(tc.findall("failure")) + list(tc.findall("error")):
            print(tc.get("classname"), tc.get("name"))
            print((fl.text or "")[:3000])
