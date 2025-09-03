{
	"jobConfig": {
		"name": "MyGlueInsertdRedshift",
		"description": "",
		"role": "arn:aws:iam::967694737627:role/glueredshiftrole",
		"command": "glueetl",
		"version": "5.0",
		"runtime": null,
		"workerType": "G.1X",
		"numberOfWorkers": 10,
		"maxCapacity": 10,
		"jobRunQueuingEnabled": false,
		"maxRetries": 0,
		"timeout": 20,
		"maxConcurrentRuns": 1,
		"security": "none",
		"scriptName": "MyGlueInsertdRedshift.py",
		"scriptLocation": "s3://my-glue-etl-project7/script/",
		"language": "python-3",
		"spark": false,
		"sparkConfiguration": "standard",
		"jobParameters": [],
		"tags": [],
		"jobMode": "DEVELOPER_MODE",
		"createdOn": "2025-09-03T07:05:56.333Z",
		"developerMode": true,
		"connectionsList": [
			"tufail-Jdbc connection"
		],
		"temporaryDirectory": "s3://my-glue-etl-project7/temp/",
		"glueHiveMetastore": true,
		"etlAutoTuning": true,
		"metrics": true,
		"observabilityMetrics": true,
		"bookmark": "job-bookmark-disable",
		"sparkPath": "s3://aws-glue-assets-967694737627-us-east-1/sparkHistoryLogs/",
		"flexExecution": false,
		"minFlexWorkers": null,
		"maintenanceWindow": null
	},
	"dag": {
		"node-1756882842231": {
			"nodeId": "node-1756882842231",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [
				"node-1756882704715"
			],
			"name": "Change Schema",
			"generatedNodeName": "ChangeSchema_node1756882842231",
			"classification": "Transform",
			"type": "ApplyMapping",
			"mapping": [
				{
					"toKey": "new_year",
					"fromPath": [
						"new_year"
					],
					"toType": "string",
					"fromType": "string",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "cnt",
					"fromPath": [
						"cnt"
					],
					"toType": "long",
					"fromType": "bigint",
					"dropped": false
				},
				{
					"toKey": "qty",
					"fromPath": [
						"qty"
					],
					"toType": "long",
					"fromType": "bigint",
					"dropped": false
				}
			],
			"parentsValid": true,
			"calculatedType": "",
			"codeGenVersion": 2
		},
		"node-1756882875900": {
			"nodeId": "node-1756882875900",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [
				"node-1756882842231"
			],
			"name": "Amazon Redshift",
			"generatedNodeName": "AmazonRedshift_node1756882875900",
			"classification": "DataSink",
			"type": "AmazonRedshift",
			"streamingBatchInterval": 100,
			"data": {
				"accessType": "catalog",
				"sourceType": "table",
				"connection": null,
				"schema": null,
				"catalogDatabase": {
					"value": "mtdatabse",
					"label": "mtdatabse",
					"description": "-"
				},
				"catalogRedshiftTable": "product_tab_def",
				"catalogRedshiftSchema": "public",
				"table": null,
				"catalogTable": {
					"value": "dev_public_product_tab_def",
					"label": "dev_public_product_tab_def",
					"description": "-"
				},
				"tempDir": "s3://aws-glue-assets-967694737627-us-east-1/temporary/",
				"iamRole": null,
				"sampleQuery": null,
				"preAction": null,
				"postAction": null,
				"action": "append",
				"tableSchema": [
					{
						"value": "new_year",
						"label": "new_year",
						"description": "VARCHAR"
					},
					{
						"value": "cnt",
						"label": "cnt",
						"description": "BIGINT"
					},
					{
						"value": "qty",
						"label": "qty",
						"description": "BIGINT"
					}
				],
				"selectedColumns": [],
				"crawlerConnection": "tufail-Jdbc connection",
				"tablePrefix": null,
				"upsert": false,
				"mergeAction": "simple",
				"mergeWhenMatched": "update",
				"mergeWhenNotMatched": "insert",
				"mergeClause": null,
				"stagingTable": "public.product_tab_def_temp_61bjrb",
				"advancedOptions": []
			},
			"calculatedType": "",
			"codeGenVersion": 2
		},
		"node-1756882704715": {
			"nodeId": "node-1756882704715",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [],
			"name": "Amazon S3 source",
			"generatedNodeName": "AmazonS3source_node1756882704715",
			"classification": "DataSource",
			"type": "S3",
			"isCatalog": false,
			"format": "parquet",
			"paths": [
				"s3://my-glue-etl-project7/output/"
			],
			"compressionType": null,
			"exclusions": [],
			"groupFiles": null,
			"groupSize": null,
			"recurse": true,
			"maxBand": null,
			"maxFilesInBand": null,
			"additionalOptions": {
				"boundedSize": null,
				"boundedFiles": null,
				"enableSamplePath": false,
				"samplePath": "s3://my-glue-etl-project7/output/run-1756871213083-part-block-0-r-00005-snappy.parquet",
				"boundedOption": null
			},
			"outputSchemas": [
				[
					{
						"key": "new_year",
						"fullPath": [
							"new_year"
						],
						"type": "string",
						"glueStudioType": null,
						"children": null
					},
					{
						"key": "cnt",
						"fullPath": [
							"cnt"
						],
						"type": "bigint",
						"glueStudioType": null,
						"children": null
					},
					{
						"key": "qty",
						"fullPath": [
							"qty"
						],
						"type": "bigint",
						"glueStudioType": null,
						"children": null
					}
				]
			],
			"calculatedType": "",
			"codeGenVersion": 2
		}
	},
	"hasBeenSaved": false,
	"usageProfileName": null,
	"script": "import sys\r\nfrom awsglue.transforms import *\r\nfrom awsglue.utils import getResolvedOptions\r\nfrom pyspark.context import SparkContext\r\nfrom awsglue.context import GlueContext\r\nfrom awsglue.job import Job\r\nfrom awsglue.dynamicframe import DynamicFrame\r\n\r\n# Get job arguments\r\nargs = getResolvedOptions(sys.argv, ['JOB_NAME'])\r\n\r\n# Initialize Spark/Glue Context\r\nsc = SparkContext()\r\nglueContext = GlueContext(sc)\r\nspark = glueContext.spark_session\r\njob = Job(glueContext)\r\njob.init(args['JOB_NAME'], args)\r\n\r\n# ------------------------------------------------------\r\n# Step 1: Read data from S3 (Parquet files from previous ETL job)\r\n# ------------------------------------------------------\r\nAmazonS3source_node = glueContext.create_dynamic_frame.from_options(\r\n    format_options={},\r\n    connection_type=\"s3\",\r\n    format=\"parquet\",\r\n    connection_options={\r\n        \"paths\": [\"s3://my-glue-etl-project7/output/\"],  # your previous ETL output\r\n        \"recurse\": True\r\n    },\r\n    transformation_ctx=\"AmazonS3source_node\"\r\n)\r\n\r\n# ------------------------------------------------------\r\n# Step 2: Change Schema / Rename Columns\r\n# new_year → year\r\n# cnt → noofcustomer\r\n# qty → quantity\r\n# ------------------------------------------------------\r\nChangeSchema_node = ApplyMapping.apply(\r\n    frame=AmazonS3source_node,\r\n    mappings=[\r\n        (\"new_year\", \"string\", \"year\", \"string\"),\r\n        (\"cnt\", \"long\", \"noofcustomer\", \"long\"),\r\n        (\"qty\", \"long\", \"quantity\", \"long\")\r\n    ],\r\n    transformation_ctx=\"ChangeSchema_node\"\r\n)\r\n\r\n# ------------------------------------------------------\r\n# Step 3: Write to Amazon Redshift\r\n# Target table: public.product_tab_def\r\n# Temp folder: s3://my-glue-etl-project7/temp/\r\n# ------------------------------------------------------\r\nAmazonRedshift_node = glueContext.write_dynamic_frame.from_options(\r\n    frame=ChangeSchema_node,\r\n    connection_type=\"redshift\",\r\n    connection_options={\r\n        \"redshiftTmpDir\": \"s3://my-glue-etl-project7/temp/\",\r\n        \"useConnectionProperties\": \"true\",\r\n        \"dbtable\": \"public.product_tab_def\",\r\n        \"connectionName\": \"tufail-Jdbc connection\"\r\n    },\r\n    transformation_ctx=\"AmazonRedshift_node\"\r\n)\r\n\r\n# Commit job\r\njob.commit()\r\n\r\n"
}