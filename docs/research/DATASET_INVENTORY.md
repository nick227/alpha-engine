# Historical dataset inventory (Track B spike)

Candidate sources for local research acquisition. Priority is historical depth, point-in-time integrity, affordability, and subject diversity. Obvious financial relationships are not required.

Status: inventory only. No new adapters in this spike.

Already in `observations.db`: ALFRED vintages for selected FRED series, SEC XBRL facts, Wikipedia pageviews, short ApeWisdom snapshots.

| Domain | Source | Depth | Point-in-time | Licence / cost | Geography / grain | Ingest / storage | Verdict |
|---|---|---|---|---|---|---|---|
| Economic indicators | ALFRED / FRED | Many series from 1940s–2000s; warehouse load currently from ~2005 | Strong: `realtime_start` vintages | Free API key; FRED terms | US / national series | Already loaded for core macro; extend series list | P0 keep and extend |
| Economic indicators | BLS API | Long published history | Weak: latest revised values only | Free key; public domain with citation | US | Use ALFRED mirrors for PIT studies | P0 via ALFRED, not BLS API |
| Economic indicators | BEA API | NIPA from 1929/1947 depending on table | Weak: current values; vintage archives are separate | Free key; public domain | US | PIT needs ALFRED or BEA release archives | P0 via ALFRED where mirrored |
| Energy | ALFRED `DCOILWTICO` | `applies_at` from 2005 in warehouse; contemporaneous vintages from 2011-04 | Strong after 2011-04; pre-2011 vintages collapse to first ALFRED date | Free | Cushing WTI daily | Already loaded | P0 for MR 2 with 2011 cut |
| Energy | EIA API v2 RWTC | Daily WTI from 1986 | Latest published values; weekly stocks revised in monthly report | Free key; US public domain | US / series | Better pre-2011 price history than current ALFRED load; vintage story still needs care | P0 next energy adapter |
| Geopolitical events | GDELT 1.0 / 2.0 | Events from 1979; 2.0 from 2015, 15-minute updates | Event date vs `DATEADDED` / file time must be stored separately | Free with attribution | Global, geocoded | Large files; keep local | P0 |
| Weather | NOAA GHCN-Daily | Station records up to 175+ years | Observation date vs publication lag of 1–2 days | NOAA CC0; some non-US WMO commercial limits | Global stations | Bulk station files better than CDO API limits | P1 |
| Transportation | BTS TranStats T-100 | Monthly from 1990 | Release lag; monthly grain | US government | US airports / carriers | Bulk downloads | P1 |
| Transportation | BTS DB1B / DB1C | DB1B quarterly sample through 2025-06; DB1C monthly from 2025-07 | Quarterly/monthly release lag | US government | US itineraries, fares | Large; closest public airfare proxy | P1 |
| Government spending | USAspending.gov | Awards from FY2001 | `action_date` vs last modified; DOD 90-day delay | Open with D&B limits | US, agency, place of performance | Bulk API, no key | P1 |
| Corporate activity | SEC EDGAR | Filings; warehouse XBRL for 120 names | Strong: `filed` date | Public | US issuers | Already loaded for fundamentals | P1 extend coverage |
| Agriculture | USDA NASS Quick Stats | Census years plus surveys; some series decades deep | Published estimates; revision vintages uneven | Free key; public domain with API notice | US national/state/county | 50k row API cap | P1 |
| International trade | Census trade API | Monthly from 2010; totals from 1987 | ~40-day release lag; annual revisions | Free key; public domain | US partner/HS/port | Prefer Census over Comtrade for US PIT | P1 |
| International trade | UN Comtrade | Annual from 1962 | Publication dates available; not a vintage archive | Free tier limited; redistribution restricted | Global | Licence weaker than Census | P1 only for non-US reporters |
| Public attention | Wikipedia pageviews | Warehouse 2015-07 onward | Day D usable from D+1 | CC0 | Entity / article | Already loaded | P1 keep |
| Employment | ALFRED ICSA, UNRATE | Warehouse ICSA/UNRATE | Strong vintages | Free | US | Already loaded | P1 keep |
| Consumer behaviour | Census MARTS via ALFRED `RSAFS` | FRED 1992 onward; Census historical releases older | Use ALFRED vintages | Free | US monthly | Add series to ALFRED loader | P2 |
| Consumer behaviour | BEA PCE via ALFRED | 1959 onward on FRED | Use ALFRED vintages | Free | US monthly | Add series to ALFRED loader | P2 |
| Freight / shipping | BTS freight; public freight indices | Varies | Often latest revised | Mixed | US / global | Verify each index licence before ingest | P2 |

## Acquisition rules

- Keep backfills local. Do not put these stores on Railway.
- Store `applies_at` and `available_at` separately for every new Dataset.
- Prefer sources with vintages or explicit publication timestamps.
- Do not treat latest-revised APIs (BLS, BEA, current FRED) as point-in-time.
- GDELT event date is not availability. EIA/ALFRED observation date is not availability.
- Long-tail series with no obvious market link stay eligible.

## Loaded acquisitions

| Source | Datasets | Coverage | Availability rule | Module |
|---|---|---|---|---|
| GDELT 1.0 daily event counts (`normfiles/daily.csv`, `daily_country.csv`) | `gdelt:events:global` plus 25 countries (FIPS codes in `COUNTRIES`) | 1979-01-01 onward; six rows dated 1920-01-01..06 are artifacts and are dropped | Event dates before 2013-04-01 (the backfile) become available on 2013-04-01; later event dates the next day. Counts are not versioned. | `app/research/gdelt.py` |
| EIA bulk archives (`PET.zip`, `NG.zip`) | 26 weekly series (`eia.SERIES`): petroleum stocks and flows, refinery utilization, product demand, retail diesel, natural gas storage (lower 48 and 5 regions) | 1982 onward for most petroleum stocks; 1990–1994 for flows and diesel; 2010 for gas storage | Petroleum report week end + 5 days; gas storage week end + 6 days; retail diesel date + 1 day. Latest revised values only: historical revisions are not captured. Retail gasoline, WTI and Henry Hub stay on ALFRED. | `app/research/eia.py` |
| BTS TranStats T-100 Segment (All Carriers), one zip per year via the TranStats download form | `bts:t100:passengers`, `seats`, `departures`, `freight`: US monthly totals, summed over every carrier segment (foreign carriers included) | 1990 onward | First day of the fourth month after the data month (January -> May 1). Latest revised values only. | `app/research/bts_t100.py` |
| NOAA NCEI Storm Events Database (latest file version per year) | 14 monthly US series (`noaa_storms.CLASSES`): tornadoes, strong tornadoes, hail, thunderstorm wind, flash floods, floods, winter storms, heat, extreme cold, drought reports, wildfires, tropical impacts, direct deaths, property damage | Tornadoes from 1950; hail and thunderstorm wind from 1955; other classes, deaths and damage from 1996 (when NOAA began recording all types) | First day of the fifth month after the event month (estimated). Latest file version only; report counts grow with observing networks. | `app/research/noaa_storms.py` |
| US Drought Monitor (NDMC, USDA, NOAA) statistics service | 10 weekly series: contiguous US share of area in moderate, severe, extreme and exceptional drought; severe-or-worse share for Iowa, Illinois, Nebraska, Kansas, Texas and California | Weekly from 2000-01-04 | Tuesday map released Thursday: map date + 2 days (estimated from the fixed schedule). Maps are not revised (as published). | `app/research/drought_monitor.py` |
| USGS ComCat earthquake catalog (FDSN event service) | 5 daily count series: worldwide magnitude 5+, 6+ and 7+; Oklahoma-area magnitude 3+ (wastewater-injection earthquakes); California-area magnitude 4+ | Daily from 1973-01-01, zero-filled | Next day from 2000; 45 days before 2000 (PDE bulletins). Both estimated. Magnitudes and locations are revised after review (latest revised). | `app/research/usgs_quakes.py` |
| NOAA GHCN-Daily station files (`by_station/*.csv.gz`) | 37 daily series at 17 stations (`noaa_ghcn.STATIONS`): max temperature and precipitation everywhere, snowfall at New York, Chicago and Minneapolis; US cities, farm-belt stations, London, Tokyo, Beijing, Mumbai, Sao Paulo | Full station history (Central Park from 1869, Champaign from 1902); international stations end around August 2025 in GHCN | Observation date + 2 days (estimated). Quality-flagged values are rejected; values are the latest GHCN release. Temperature rolls up by mean, rain and snow by sum. | `app/research/noaa_ghcn.py` |
| BTS Average Domestic Airline Itinerary Fares (DB1B 10% ticket sample), one spreadsheet per quarter | US average fare plus fares from ATL, ORD, DFW, DEN, LAX and JFK (nominal USD) | Quarterly from 1993 Q1 | First day of the sixth month after the quarter's last month (estimated). Latest published values. | `app/research/bts_fares.py` |
| USAspending.gov spending-over-time API | 9 monthly series of new federal obligations (nominal USD): all contracts; contracts at Defense, Health and Human Services, Energy, NASA, Homeland Security and Veterans Affairs; all grants; all loans (face value) | Monthly from October 2007 (fiscal 2008) | First day of the second month after (civilian contracts, grants, loans) or fourth month after (Defense, which delays public reporting 90 days); estimated. Months not yet released by that rule are skipped. Later modifications revise past months (latest revised). | `app/research/usaspending.py` |

Raw downloads with checksums live in `~/alpha-research/raw/`. Register catalog specs with `python -m app.research.dataset_adapter seed`.

## Next acquisition after MR 2

Adapters for these sources are still outstanding. MR 2 Studies read the existing warehouse only.

1. EIA weekly series loaded (above); daily spot prices stay on ALFRED
2. GDELT daily counts loaded (above); event-level rows (DATEADDED as `available_at`) remain outstanding
3. ALFRED expansion: retail sales, PCE, additional BLS/BEA mirrors
4. NOAA GHCN subset for agricultural regions
5. BTS T-100 monthly totals loaded (above); DB1B average fares loaded (above); route-level DB1B market data remains outstanding
