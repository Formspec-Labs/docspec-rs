import pandas as pd
from docspec_function import scalar_function


@scalar_function
def turnout_band(turnout):
    return pd.cut(
        turnout.to_pandas(), [0, 0.4, 0.7, 1], labels=["low", "middle", "high"]
    ).astype(object)
