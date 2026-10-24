# Guide diagrams

Mermaid sources for the images in `../images/`. Re-render after editing (uses an installed Chrome):

```bash
echo '{"executablePath":"C:/Program Files/Google/Chrome/Application/chrome.exe"}' > puppeteer.json
for f in component write-path read-path raft-states lsm; do
  PUPPETEER_SKIP_DOWNLOAD=true npx -y @mermaid-js/mermaid-cli@11.4.0 \
    -i $f.mmd -o ../images/$f.png -p puppeteer.json -b white -s 2 -w 1300
done
python ../../../scripts/charts.py          # benchmark charts (SVG)
python ../../../scripts/build_guide_pdf.py # assemble the guide and render the PDF
```
