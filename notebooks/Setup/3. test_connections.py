# Databricks notebook source
# MAGIC %md
# MAGIC **Notebook name:** 3. test_connections.      
# MAGIC **Functionality:** Tests account and workspace connections and writes workspaces that can be connected with status into the config file

# COMMAND ----------

# MAGIC %run ../Includes/install_sat_sdk

# COMMAND ----------

# MAGIC %run ../Utils/initialize

# COMMAND ----------

# MAGIC %run ../Utils/common

# COMMAND ----------

hostname = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().getOrElse(None)
cloud_type = getCloudType(hostname)
clusterid = spark.conf.get("spark.databricks.clusterUsageTags.clusterId")

# COMMAND ----------

#replace values for accounts exec
token = 'dapijedi'
if cloud_type =='azure': #use client secret
  client_secret = dbutils.secrets.get(json_['master_name_scope'], json_["client_secret_key"])
  json_.update({'token':token, 'client_secret': client_secret})
elif ((cloud_type =='aws' or cloud_type =='gcp') and json_['use_sp_auth'].lower() == 'true'):  
    client_secret = dbutils.secrets.get(json_['master_name_scope'], json_["client_secret_key"])
    json_.update({'token':'dapijedi', 'client_secret': client_secret})
    mastername =' ' # this will not be present when using SPs
    masterpwd = ' '  # we still need to send empty user/pwd.
    json_.update({'token':'dapijedi', 'mastername':mastername, 'masterpwd':masterpwd})

json_.update({'url':hostname, 'workspace_id': 'accounts', 'cloud_type': cloud_type, 'clusterid':clusterid})


# COMMAND ----------

import requests
from core.dbclient import SatDBClient

def test_connection(jsonarg, accounts_test=False):
  db_client = SatDBClient(jsonarg)
  token = db_client.get_temporary_oauth_token()
  if accounts_test == True:
    hostname='Accounts'
    workspace_id='Accounts_Cred'
  else:
    hostname=jsonarg['url']
    workspace_id = jsonarg['workspace_id']
  is_successful_ws=False
  try:
    is_successful_ws = db_client.test_connection(master_acct=accounts_test)
    if is_successful_ws == True:
      loggr.info(f"{hostname} {workspace_id} : Connection successful!")
    else:
      loggr.info(f"Unsuccessful {hostname} {workspace_id} connection. Verify credentials.")
  except requests.exceptions.RequestException as e:
    is_successful_ws=False
    loggr.exception(f"Unsuccessful {hostname} {workspace_id} workspace connection. Verify credentials.")
  except Exception:
    is_successful_ws=False
    loggr.exception("Exception encountered")
  finally:
    stat_tuple = (workspace_id, is_successful_ws)     
  return stat_tuple

# COMMAND ----------

# master account connection test (skip when running workspace-only)
if not json_.get("workspace_only", False):
    ret_tuple = test_connection(json_, True)
    if not ret_tuple[1]:
        loggr.info("Unsuccessful Account connection. Verify credentials.")
        dbutils.notebook.exit("Unsuccessful account connection. Verify credentials.")
    else:
        loggr.info("Account Connection successful!")
else:
    loggr.info("Workspace-only mode enabled: skipping account-level connection test.")

# COMMAND ----------
# Build configured_workspaces view.
if json_.get("workspace_only", False):
    # Build a minimal one-row dataframe for the current workspace so downstream logic works.
    from pyspark.sql import Row
    # hostname variable was set earlier as the workspace URL
    deployment_url = hostname.replace("https://", "").replace("http://", "")
    current_workspace = get_context().workspaceId

    # Create a Row with the fields readWorkspaceConfigFile normally provides.
    row = Row(
        workspace_id = current_workspace,
        deployment_url = deployment_url,
        workspace_name = "current_workspace",
        workspace_status = "RUNNING",
        sso_enabled = False,
        scim_enabled = False,
        vpc_peering_done = False,
        object_storage_encrypted = False,
        table_access_control_enabled = False,
        analysis_enabled = True
    )
    dfexist = spark.createDataFrame([row])
else:
    dfexist = readWorkspaceConfigFile()

# Only keep workspaces that have analysis_enabled = True (same behavior as original)
dfexist.filter(dfexist.analysis_enabled==True).createOrReplaceTempView('configured_workspaces')

# If serverless compute, filter to current workspace (existing behavior)
serverless_filter = ""
if is_serverless:
    serverless_filter = " where workspace_id = '" + get_context().workspaceId + "'"

workspacesdf = spark.sql(f"select * from `configured_workspaces` {serverless_filter}")
display(workspacesdf)
if len(workspacesdf.take(1))==0:
    dbutils.notebook.exit("Workspace list is empty. At least one should be configured for analysis")
workspaces = workspacesdf.collect()

# COMMAND ----------

#Based on the connection test, modify the connection_test flag so rogue workspaces are not included in the analysis
def modifyWorkspaceConfigFile(input_connection_arr):
  print(input_connection_arr)
  dfworkspaces = readWorkspaceConfigFile()
  if len(dfworkspaces.take(1))==0 or not input_connection_arr:
    loggr.info('No changes to workspace config file')
    return
  
  dfworkspaces.createOrReplaceTempView('allwsm')
  schema = 'workspace_id string, connection_test boolean'
  spark.createDataFrame(input_connection_arr, schema).createOrReplaceTempView('incomsm')
  #incomsm has only analysis_enabled true, lets add the false rows too use left outer join.
  dfmerge = spark.sql(f'''select 
          allwsm.workspace_id,
          allwsm.deployment_url,
          allwsm.workspace_name,
          allwsm.workspace_status,
          allwsm.sso_enabled,
          allwsm.scim_enabled,
          allwsm.vpc_peering_done,
          allwsm.object_storage_encrypted,
          allwsm.table_access_control_enabled,
          coalesce(incomsm.connection_test, False) as connection_test, 
          allwsm.analysis_enabled 
            from allwsm left outer join incomsm on allwsm.workspace_id=incomsm.workspace_id''')
  
  display(dfmerge)
  prefix = getConfigPath()
  dfmerge.toPandas().to_csv(f'{prefix}/workspace_configs.csv', mode='w', index=False, header=True) #Databricks Runtime 11.2 or above.

# COMMAND ----------

input_status_arr=[]

for ws in workspaces:
  import json
  
  hostname = 'https://' + ws.deployment_url
  workspace_id = ws.workspace_id
  clusterid = spark.conf.get("spark.databricks.clusterUsageTags.clusterId")
  json_.update({'url':hostname, 'workspace_id': workspace_id,  'clusterid':clusterid})  

  token = ''
  if cloud_type =='azure': #use client secret
    client_secret = dbutils.secrets.get(json_['master_name_scope'], json_["client_secret_key"])
    json_.update({'token':token, 'client_secret': client_secret})
  elif ((cloud_type =='aws' or cloud_type =='gcp') and json_['use_sp_auth'].lower() == 'true'):  
    client_secret = dbutils.secrets.get(json_['master_name_scope'], json_["client_secret_key"])
    json_.update({'token':token, 'client_secret': client_secret})
    mastername =' ' # this will not be present when using SPs
    masterpwd = ' '  # we still need to send empty user/pwd.
    json_.update({'token':token, 'mastername':mastername, 'masterpwd':masterpwd})
      
  if (json_['use_mastercreds']) is False:
    tokenscope = json_['workspace_pat_scope']
    tokenkey = f"{json_['workspace_pat_token_prefix']}-{json_['workspace_id']}"
    try:
      token = dbutils.secrets.get(tokenscope, tokenkey)
    except Exception as e:#pat may not be setup.
      loggr.info(f"\033[1m {e} - {tokenscope}:{tokenkey}\033[0m")
      ret_tuple=(ws.workspace_id, False)
      input_status_arr.append(ret_tuple)
      loggr.info(f"\033[1m{hostname} workspace connection. Connection Status: {ret_tuple[1]}\033[0m") 
      continue;
    json_.update({'token':token})
    
  ret_tuple = test_connection(json_, False)  
  input_status_arr.append(ret_tuple)
  loggr.info(f"\033[1m{hostname} workspace connection. Connection Status: {ret_tuple[1]}\033[0m")    
  
modifyWorkspaceConfigFile(input_status_arr)

# COMMAND ----------

dbutils.notebook.exit('OK')
