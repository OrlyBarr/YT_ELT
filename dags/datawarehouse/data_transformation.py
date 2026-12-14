from datetime import timedelta


def parse_duration(duration_str):

    duration_str = duration_str.replace("P", "").replace("T", "")

    components = ['D','H','M','S']
    values = {'D':0, 'H':0, 'M':0, 'S':0}

    for component in components:
        if component in duration_str:
            value, duration_str = duration_str.split(component)
            values[component] = int(value)

    total_duration = timedelta(
        days = values['D'], hours = values['H'], minutes = values["M"], seconds = values["S"]
    )

    return total_duration


def transform_data(row):

        duration_td = parse_duration(row['Duration'])

        # A timedelta is saved as a Postgres INTERVAL, which, unlike TIME, has no 24-hour limit.
        row['Duration'] = duration_td

        row['Video_Type'] = 'Short' if duration_td.total_seconds() <= 60 else 'Normal'

        return row






