import json
import os

with open("data/datapackage.json") as f:
    content = f.read()
    json_data = json.loads(content)

print("Updating metadata...")

# Set correct metadata
json_data["name"] = "covid-19"
json_data["title"] = 'COVID-19 Cases and Deaths'
json_data["description"] = (
    'Johns Hopkins University counted more than 6 million COVID-19 deaths and 500 million recorded cases '
    'worldwide by April 2022. Running totals for each day of confirmed cases and deaths by country, and for the US by '
    'county, from January 2020 to April 2022, with recoveries until August 2021, from the Johns Hopkins University CSSE tracker; this copy '
    'is no longer updated.'
)
json_data["views"] = [{'name': 'world-deaths',
  'title': 'Johns Hopkins counted more than 6 million COVID-19 deaths by April 2022',
  'resourceName': 'worldwide-aggregate',
  'specType': 'plot',
  'spec': {'dateFields': ['Date'],
           'height': 380,
           'marginLeft': 56,
           'x': {'label': None},
           'y': {'grid': True,
                 'label': 'Reported deaths, cumulative',
                 'tickFormat': '~s',
                 'domain': [0, 7000000]},
           'marks': [{'type': 'areaY',
                      'x': 'Date',
                      'y': 'Deaths',
                      'y1': 0,
                      'fill': '#111827',
                      'fillOpacity': 0.06,
                      'tip': False},
                     {'type': 'line', 'x': 'Date', 'y': 'Deaths', 'stroke': '#111827', 'tip': True},
                     {'type': 'text',
                      'staticData': [{'Date': '2020-12-31',
                                      'v': 1879122,
                                      'label': '1.9 million by end of 2020'}],
                      'x': 'Date',
                      'y': 'v',
                      'text': 'label',
                      'textAnchor': 'end',
                      'dx': -6,
                      'dy': -8},
                     {'type': 'text',
                      'staticData': [{'Date': '2022-04-16',
                                      'v': 6197159,
                                      'label': '6.2 million, April 2022'}],
                      'x': 'Date',
                      'y': 'v',
                      'text': 'label',
                      'textAnchor': 'end',
                      'dx': -6,
                      'dy': -10}]}},
 {'name': 'world-cases',
  'title': 'More than 200 million cases were recorded in early 2022, as Omicron spread',
  'resourceName': 'worldwide-aggregate',
  'specType': 'plot',
  'spec': {'dateFields': ['Date'],
           'height': 380,
           'marginLeft': 56,
           'x': {'label': None},
           'y': {'grid': True,
                 'label': 'Recorded cases, cumulative',
                 'tickFormat': '~s',
                 'domain': [0, 550000000]},
           'marks': [{'type': 'ruleX',
                      'staticData': [{'Date': '2021-12-31'}],
                      'x': 'Date',
                      'stroke': '#8b929d',
                      'strokeDasharray': '4,4',
                      'tip': False},
                     {'type': 'line',
                      'x': 'Date',
                      'y': 'Confirmed',
                      'stroke': '#111827',
                      'tip': True},
                     {'type': 'text',
                      'staticData': [{'Date': '2021-12-31',
                                      'v': 288702918,
                                      'label': '290 million at end of 2021'}],
                      'x': 'Date',
                      'y': 'v',
                      'text': 'label',
                      'fontSize': 11,
                      'textAnchor': 'end',
                      'dx': -6},
                     {'type': 'text',
                      'staticData': [{'Date': '2022-04-16',
                                      'v': 504155459,
                                      'label': '500 million, April 2022'}],
                      'x': 'Date',
                      'y': 'v',
                      'text': 'label',
                      'textAnchor': 'end',
                      'dx': -6,
                      'dy': -10}]}}]

# Set the correct format for dates
for resource in json_data["resources"]:
    for field in resource["schema"]["fields"]:
        if field.get("name") == "Date":
            field["format"] = "%Y-%m-%d"

with open("datapackage.json", "w") as f:
    json.dump(json_data, f, sort_keys=True, indent=2)

os.unlink("data/datapackage.json")
