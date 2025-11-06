import pyspark.sql.functions as F


def get_pyspark_compatible_dict(data):
  new_data = []
  keys = list(data.keys())
  for i in range(len(data[keys[0]])):
    ndict = {}
    for key in keys:
      ndict[key] = data[key][i]
    new_data.append(ndict)
  return new_data


def groupby_apply_describe(df, groupby_col, stats_col):
  """From a grouby df object provide the stats
    of describe for each key in the groupby object.

    Parameters
    ----------
    df : spark dataframe groupby object
    col : column to compute statistics on
    
    """
  output = df.groupby(groupby_col).agg(
      F.count(stats_col).alias("count"),
      F.mean(stats_col).alias("mean"),
      F.stddev(stats_col).alias("std"),
      F.min(stats_col).alias("min"),
      F.expr(f"percentile({stats_col}, array(0.25))")[0].alias("%25"),
      F.expr(f"percentile({stats_col}, array(0.5))")[0].alias("%50"),
      F.expr(f"percentile({stats_col}, array(0.75))")[0].alias("%75"),
      F.max(stats_col).alias("max"),
  )
  return output.orderBy(groupby_col)
