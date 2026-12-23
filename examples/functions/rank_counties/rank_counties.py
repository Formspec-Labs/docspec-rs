from docspec_function import table_function


@table_function
def rank_counties(tables, parameters):
    counties = tables["counties"].to_pandas()
    counties["turnout"] = counties.voters / counties.registered
    counties["rank"] = counties.turnout.rank(ascending=False, method="min").astype(int)
    return counties.sort_values(["rank", "county"])[["county", "turnout", "rank"]]
