<a className="gh-badge" href="https://datahub.io/core/covid-19"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

# COVID-19 dataset

Johns Hopkins University's COVID-19 count gives North Korea one case and six deaths. Worldwide it recorded 6.9 million deaths and 677 million cases by 9 March 2023, the last day before it stopped collecting. Running totals for each day of confirmed cases and deaths by country, and for the US by county, from January 2020 to March 2023, with recoveries until August 2021. COVID-19 is caused by the [SARS-CoV-2 coronavirus][sars2]; the World Health Organization declared it a pandemic on 11 March 2020.

[covid]: https://en.wikipedia.org/wiki/Coronavirus_disease_2019
[sars2]: https://en.wikipedia.org/wiki/Severe_acute_respiratory_syndrome_coronavirus_2

This dataset includes time series data tracking the number of people affected by COVID-19 worldwide, including:

- cases of Coronavirus infection: confirmed ones, plus probable ones where a country or state reported them
- the number of people who have reportedly died of or with Coronavirus, again including probable deaths where reported
- the number of people who have reportedly recovered from it

All counts are running totals up to each date, not new cases or deaths on that day. Johns Hopkins stopped collecting recoveries in August 2021 and put 0 for every country from 5 August; here those cells are empty. Earlier zeros can also mean "not reported": the United States, Sweden and Belgium, for example, show no recoveries on 4 August 2021 despite more than a million cases each. Canada has recoveries only as a national figure, so its provinces are always empty.

## Data

The data runs from 22 January 2020 to 9 March 2023 and is complete: Johns Hopkins stopped collecting on 10 March 2023, so there is nothing more to add. (Until 26 December 2026 this copy stopped in April 2022.) Johns Hopkins corrected some earlier figures after April 2022, for 24 countries and about a fifth of US counties, and those corrections are in.

Many infections were never tested or recorded, more so from 2022 as countries cut back testing, so the case counts are well below the true number.

- `data/countries-aggregated.csv`: cases, recoveries and deaths by country and day.
- `data/time-series-19-covid-combined.csv`: the same, with provinces and territories where Johns Hopkins has them.
- `data/worldwide-aggregate.csv` and `data/worldwide-mortality-rate.csv`: world totals, and deaths as a share of recorded cases.
- `data/key-countries-pivoted.csv`: cases for eight countries, one column each.
- `data/us-counties-2020.csv`, and the same for 2021, 2022 and 2023: cases and deaths by US county and day.
- `data/us_simplified.csv`, `data/us_confirmed.csv` and `data/us_deaths.csv`: an older edition of the US county figures, to 16 April 2022, kept so that old links work. It lacks the later corrections, so don't join it to the yearly files.
- `data/reference.csv`: codes, coordinates and population for each place.

Things to know before you plot daily changes:

- **China, January 2023:** China's deaths jump by 60,000 on 15 January 2023, from 18,000 to 78,000. Most of the 18,000 were in Hong Kong, which the file counts in China. The day before, its health commission reported about 60,000 deaths in hospitals from the five weeks since 8 December. The world total jumps too. They did not happen in one day. They sit under the province "Unknown".
- **Weekly reports:** by early 2023 most countries reported about once a week or less, and some had stopped, so their totals stay flat for days or weeks and then step up. Use weekly or monthly changes rather than daily ones.
- **Falls:** a running total can go down when a country corrects its count. That happens at least once for 117 of the 201 places in the country file. France, for example, removed about 350,000 cases on 20 May 2021.
- **What a country total covers:** China includes Hong Kong and Macao, France, the United Kingdom, the Netherlands and Denmark include their overseas territories, and New Zealand includes the Cook Islands and Niue. The provinces file has them separately. Taiwan has its own row.
- **Not only countries:** the country file also lists Antarctica, two cruise ships (Diamond Princess and MS Zaandam) and the 2020 Summer and 2022 Winter Olympics. The US files have "Unassigned" and "Out of" rows for cases not tied to a county in that state.

Data is in CSV format. It is sourced from [this upstream repository](https://github.com/CSSEGISandData/COVID-19) built by the team at [Johns Hopkins University Center for Systems Science and Engineering](https://systems.jhu.edu/) (CSSE), which gathered the figures from health agencies around the world. The repository is now archived.

We have cleaned and normalized that data, for example tidying dates and consolidating several files into normalized time series. We have also added some metadata such as column descriptions and [data packaged it][dp].

You can view the data, its structure as well as download it in alternative formats (e.g. JSON) from the DataHub:

https://datahub.io/core/covid-19

[dp]: https://specs.frictionlessdata.io/data-package/

### Sources

Johns Hopkins listed these sources. Many of the links no longer work:

- Aggregated data sources:

  - World Health Organization (WHO): https://www.who.int/
  - European Centre for Disease Prevention and Control (ECDC): https://www.ecdc.europa.eu/en/geographical-distribution-2019-ncov-cases
  - DXY.cn. Pneumonia. 2020. https://web.archive.org/web/20200131184933/https://3g.dxy.cn/newh5/view/pneumonia (archived)
  - US CDC: https://www.cdc.gov/coronavirus/2019-ncov/index.html
  - BNO News: https://bnonews.com/index.php/2020/02/the-latest-coronavirus-cases/
  - WorldoMeters: https://www.worldometers.info/coronavirus/
  - 1Point3Arces: https://coronavirus.1point3acres.com/en
  - COVID Tracking Project: https://covidtracking.com/data. (US Testing and Hospitalization Data. We use the maximum reported value from "Currently" and "Cumulative" Hospitalized for our hospitalization number reported for each state.)

- US data sources at the state (Admin1) or county/city (Admin2) level:

  - Washington State Department of Health: https://www.doh.wa.gov/emergencies/coronavirus
  - Maryland Department of Health: https://coronavirus.maryland.gov/
  - New York State Department of Health: https://health.data.ny.gov/Health/New-York-State-Statewide-COVID-19-Testing/xdss-u53e/data
  - NYC Department of Health and Mental Hygiene: https://www1.nyc.gov/site/doh/covid/covid-19-data.page and https://github.com/nychealth/coronavirus-data
  - Florida Department of Health Dashboard: https://services1.arcgis.com/CY1LXxl9zlJeBuRZ/arcgis/rest/services/Florida_COVID19_Cases/FeatureServer/0
    and https://fdoh.maps.arcgis.com/apps/opsdashboard/index.html#/8d0de33f260d444c852a615dc7837c86
  - Colorado: https://covid19.colorado.gov/covid-19-data
  - Virginia: https://www.vdh.virginia.gov/coronavirus/
  - Northern Mariana Islands: https://chcc.gov.mp/coronavirusinformation.php#gsc.tab=0
  - Missouri Department of Health: https://www.arcgis.com/apps/MapSeries/index.html?appid=8e01a5d8d8bd4b4f85add006f9e14a9d
  - St. Louis City Department of Health: https://www.stlouis-mo.gov/covid-19/data/#totalsByDate
  - St. Louis County: https://stlcorona.com/resources/covid-19-statistics1/
  - Massachusetts: https://www.mass.gov/info-details/covid-19-response-reporting
  - Michigan: https://www.michigan.gov/coronavirus/0,9753,7-406-98163_98173---,00.html
  - Illinois Department of Public Health: https://dph.illinois.gov/covid19
  - Indiana State Department of Health: https://hub.mph.in.gov/dataset?q=COVID
  - Connecticut Department of Public Health: https://data.ct.gov/stories/s/COVID-19-data/wa3g-tfvc/
  - Ohio Department of Health: https://coronavirus.ohio.gov/wps/portal/gov/covid-19/home
  - Oregon Health Authority: https://govstatus.egov.com/OR-OHA-COVID-19
  - Tennessee Department of Health: https://www.tn.gov/health/cedep/ncov.html
  - Rhode Island Department of Health: https://ri-department-of-health-covid-19-data-rihealth.hub.arcgis.com/
  - Wisconsin Department of Health Services: https://www.dhs.wisconsin.gov/covid-19/data.htm
  - North Carolina City of Greenville GIS: https://www.arcgis.com/apps/opsdashboard/index.html#/7aeac695cafa4065ba1505b1cfa72747
  - Iowa State Government: https://coronavirus.iowa.gov/
  - Minnesota Department of Health: https://www.health.state.mn.us/diseases/coronavirus/situation.html
  - Alabama Samford University's Department of Geography and Sociology: https://experience.arcgis.com/experience/e03f87e48a234feebbad27d0ee7ff824
  - Mississippi State Department of Health: https://msdh.ms.gov/msdhsite/_static/14,0,420.html
  - Nebraska Department of Health and Human Services: https://nebraska.maps.arcgis.com/apps/opsdashboard/index.html#/4213f719a45647bc873ffb58783ffef3
  - South Carolina Department of Health and Environmental Control: https://scdhec.gov/infectious-diseases/viruses/coronavirus-disease-2019-covid-19/sc-testing-data-projections-covid-19
  - Nevada Department of Health and Human Services: https://nvhealthresponse.nv.gov/
  - New Jersey Department of Health: https://covid19.nj.gov/

- Non-US data sources at the country/region (Admin0) or state/province (Admin1) level:
  - National Health Commission of the People’s Republic of China (NHC):
    http://www.nhc.gov.cn/xcs/yqtb/list_gzbd.shtml
  - China CDC (CCDC): http://weekly.chinacdc.cn/news/TrackingtheEpidemic.htm
  - Hong Kong Department of Health: https://www.chp.gov.hk/en/features/102465.html
  - Macau Government: https://www.ssm.gov.mo/portal/
  - Taiwan CDC: https://sites.google.com/cdc.gov.tw/2019ncov/taiwan?authuser=0
  - Government of Canada: https://www.canada.ca/en/public-health/services/diseases/coronavirus.html
  - Australia Government Department of Health: https://www.health.gov.au/news/coronavirus-update-at-a-glance
  - COVID Live (Australia): https://www.covidlive.com.au/
  - Ministry of Health Singapore (MOH): https://www.moh.gov.sg/covid-19
  - Italy Ministry of Health: http://www.salute.gov.it/nuovocoronavirus
  - Dati COVID-19 Italia (Italy): https://github.com/pcm-dpc/COVID-19/tree/master/dati-regioni
  - French Government: https://dashboard.covid19.data.gouv.fr/ and https://github.com/opencovid19-fr/data/blob/master/dist/chiffres-cles.json
  - OpenCOVID19 France: https://github.com/opencovid19-fr
  - Palestine (West Bank and Gaza): https://corona.ps/details
  - Israel: https://govextra.gov.il/ministry-of-health/corona/corona-virus/
  - Ministry of Health, Republic of Kosovo: https://kosova.health/ and https://covidks.s3.amazonaws.com/data.json
  - Berliner Morgenpost (Germany): https://interaktiv.morgenpost.de/corona-virus-karte-infektionen-deutschland-weltweit/
  - rtve (Spain): https://www.rtve.es/noticias/20200514/mapa-del-coronavirus-espana/2004681.shtml
  - Ministry of Health, Republic of Serbia: https://covid19.rs/homepage-english/
  - Chile: https://www.minsal.cl/nuevo-coronavirus-2019-ncov/casos-confirmados-en-chile-covid-19/
  - Brazil Ministry of Health: https://covid.saude.gov.br/
  - Brazil: https://github.com/wcota/covid19br. Data described in [DOI: 10.1590/SciELOPreprints.362](https://doi.org/10.1590/SciELOPreprints.362)
  - Gobierono De Mexico:https://covid19.sinave.gob.mx/
  - Japan COVID-19 Coronavirus Tracker: https://covid19japan.com/#all-prefectures
  - Monitoreo del COVID-19 en Perú - Policía Nacional del Perú (PNP) - Dirección de Inteligencia (DIRIN): https://www.arcgis.com/apps/opsdashboard/index.html#/f90a7a87af2548699d6e7bb72f5547c2 and Ministerio de Salud del Perú: https://covid19.minsa.gob.pe/sala_situacional.asp
  - Colombia: https://antioquia2020-23.maps.arcgis.com/apps/opsdashboard/index.html#/a9194733a8334e27b0eebd7c8f67bd84 and [Instituto Nacional de Salud](https://www.ins.gov.co/Paginas/Inicio.aspx)
  - Russia: https://xn--80aesfpebagmfblc0a.xn--p1ai/information/
  - Ukraine: https://covid19.rnbo.gov.ua/
  - Public Health Agency of Sweden: https://experience.arcgis.com/experience/09f821667ce64bf7be6f9f87457ed9aa
  - India Ministry of Health and Family Welfare: https://www.mohfw.gov.in/
  - Government of Pakistan: http://covid.gov.pk/stats/pakistan
  - The UK Government: https://coronavirus.data.gov.uk/#category=nations&map=rate
  - Scottish Government: https://www.gov.scot/publications/coronavirus-covid-19-trends-in-daily-data/

Additional background is available in the [CSSE blog](https://systems.jhu.edu/research/public-health/ncov/), and in the [Lancet paper](https://www.thelancet.com/journals/laninf/article/PIIS1473-3099%2820%2930120-1/fulltext) ([DOI](https://doi.org/10.1016/S1473-3099%2820%2930120-1)), which includes this figure:

![countries timeline](https://i.imgur.com/X32lUEU.png)

## Preparation

`scripts/build.py` downloads the final Johns Hopkins files and writes everything in `data/` except `reference.csv`, which is a copy of the Johns Hopkins lookup table. It needs only Python 3:

```bash
python3 scripts/build.py
```

## License

This dataset is licensed under the Open Data Commons [Public Domain and Dedication License][pddl].

[pddl]: https://www.opendatacommons.org/licenses/pddl/1-0/

The data comes from a variety of public sources and was collated in the first instance via Johns Hopkins University on GitHub. We have used that data and processed it further. Given the public sources and factual nature we believe that the data is public domain and are therefore releasing the results under the Public Domain Dedication and License. Johns Hopkins University released its data under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), which asks for credit to "COVID-19 Data Repository by the Center for Systems Science and Engineering (CSSE) at Johns Hopkins University". We are also, of course, explicitly licensing any contribution of ours under that license.
