# Power BI report specification

The report is a four-page analytical product built from the pipeline's compact
CSV outputs. All money values represent wholesale purchases by Iowa retailers.

## Page 1 — Executive overview

- KPI cards: wholesale revenue, bottles, transactions, stores, vendors,
  categories, and counties
- Monthly revenue and bottle trend
- Top category and county callouts
- Date and geography filters

## Page 2 — Trends and geography

- Monthly revenue and volume trend
- County ranking and map
- Seasonal and year-over-year comparison
- County and date drill-down

For reliable map geocoding, use `County, Iowa, United States` or validated
latitude/longitude fields rather than an unqualified county name.

## Page 3 — Category, vendor, and store performance

- Category contribution to revenue and bottles
- Vendor ranking
- Store ranking
- Cross-filtering between categories, vendors, and retailers

## Page 4 — Retailer segmentation

- Model cards: 2,447 eligible retailers, 2 selected clusters, 0.4840 silhouette
- Segment size and share
- Side-by-side feature profiles
- Retailer detail table

Use business-facing labels consistently:

| Model label | Report label |
|---|---|
| Segment 1 | High-Value Diversified retailers |
| Segment 2 | Core retailers |

These are retailer purchasing segments, not consumer personas.

## Formatting checks

- Show revenue in USD with consistent K/M/B display units.
- Keep the date range visible on every page.
- Label wholesale revenue as revenue, not profit.
- Use one segment color consistently across every visual.
- Include metric definitions in tooltips or an information panel.
- Do not imply causality from descriptive trends or unsupervised clusters.
