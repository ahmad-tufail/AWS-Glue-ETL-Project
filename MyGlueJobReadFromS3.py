{
	"jobConfig": {
		"name": "MyGlueJobReadFromS3",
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
		"scriptName": "MyGlueJobReadFromS3.py",
		"scriptLocation": "s3://my-glue-etl-project7/script/",
		"language": "python-3",
		"spark": true,
		"sparkConfiguration": "standard",
		"jobParameters": [],
		"tags": [],
		"jobMode": "DEVELOPER_MODE",
		"createdOn": "2025-09-02T12:57:33.586Z",
		"developerMode": true,
		"connectionsList": [],
		"temporaryDirectory": "s3://my-glue-etl-project7/temp/",
		"glueHiveMetastore": true,
		"etlAutoTuning": true,
		"metrics": true,
		"observabilityMetrics": true,
		"bookmark": "job-bookmark-disable",
		"sparkPath": "s3://aws-glue-assets-967694737627-us-east-1/sparkHistoryLogs/",
		"flexExecution": false,
		"minFlexWorkers": null,
		"maintenanceWindow": null,
		"logging": false
	},
	"dag": {
		"node-1756815710991": {
			"nodeId": "node-1756815710991",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [
				"node-1756815658466"
			],
			"name": "Amazon S3 target",
			"generatedNodeName": "AmazonS3target_node1756815710991",
			"classification": "DataSink",
			"type": "S3",
			"streamingBatchInterval": 100,
			"format": "glueparquet",
			"compression": "snappy",
			"numberTargetPartitions": "0",
			"path": "s3://my-glue-etl-project7/output/",
			"partitionKeys": [],
			"schemaChangePolicy": {
				"enableUpdateCatalog": false,
				"updateBehavior": null,
				"database": null,
				"table": null
			},
			"updateCatalogOptions": "none",
			"autoDataQuality": {
				"isEnabled": true,
				"evaluationContext": "EvaluateDataQuality_node1756814674830"
			},
			"calculatedType": "",
			"codeGenVersion": 2
		},
		"node-1756815197434": {
			"nodeId": "node-1756815197434",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [],
			"name": "Amazon S3 bucket",
			"generatedNodeName": "AmazonS3bucket_node1756815197434",
			"classification": "DataSource",
			"type": "S3",
			"isCatalog": true,
			"database": "mtdatabse",
			"table": "product",
			"partitionPredicate": "",
			"additionalOptions": {
				"boundedSize": null,
				"boundedFiles": null,
				"boundedOption": null
			},
			"calculatedType": "CatalogS3DataSource",
			"runtimeParameters": [],
			"codeGenVersion": 2
		},
		"node-1756815658466": {
			"nodeId": "node-1756815658466",
			"dataPreview": false,
			"previewAmount": 0,
			"inputs": [
				"node-1756815197434"
			],
			"name": "applymapping",
			"generatedNodeName": "applymapping_node1756815658466",
			"classification": "Transform",
			"type": "ApplyMapping",
			"mapping": [
				{
					"toKey": "marketplace",
					"fromPath": [
						"marketplace"
					],
					"toType": "string",
					"fromType": "string",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "customer_id",
					"fromPath": [
						"customer_id"
					],
					"toType": "long",
					"fromType": "long",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "product_id",
					"fromPath": [
						"product_id"
					],
					"toType": "string",
					"fromType": "string",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "seller_id",
					"fromPath": [
						"seller_id"
					],
					"toType": "long",
					"fromType": "long",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "sell_date",
					"fromPath": [
						"sell_date"
					],
					"toType": "string",
					"fromType": "string",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "quantity",
					"fromPath": [
						"quantity"
					],
					"toType": "long",
					"fromType": "long",
					"dropped": false,
					"children": null
				},
				{
					"toKey": "year",
					"fromPath": [
						"year"
					],
					"toType": "string",
					"fromType": "string",
					"dropped": false,
					"children": null
				}
			],
			"parentsValid": true,
			"calculatedType": "",
			"codeGenVersion": 2
		}
	},
	"hasBeenSaved": false,
	"usageProfileName": null,
	"script": "import sys\r\nfrom awsglue.transforms import *\r\nfrom awsglue.utils import getResolvedOptions\r\nfrom pyspark.context import SparkContext\r\nfrom awsglue.context import GlueContext\r\nfrom awsglue.job import Job\r\nfrom pyspark.sql.functions import lit\r\nfrom awsgluedq.transforms import EvaluateDataQuality\r\nfrom awsglue.dynamicframe import DynamicFrame\r\nimport logging\r\n\r\n# ---------------- Logger Setup ----------------\r\nlogger  = logging.getLogger('my_logger')\r\nlogger.setLevel(logging.INFO)\r\nhandler = logging.StreamHandler()\r\nhandler.setLevel(logging.INFO)\r\nlogger.addHandler(handler)\r\nlogger.info('Starting Glue job')\r\n\r\n# ---------------- Glue Context ----------------\r\nargs = getResolvedOptions(sys.argv, ['JOB_NAME'])\r\nsc = SparkContext()\r\nglueContext = GlueContext(sc)\r\nspark = glueContext.spark_session\r\njob = Job(glueContext)\r\njob.init(args['JOB_NAME'], args)\r\n\r\n# ---------------- Data Quality Rules ----------------\r\nDEFAULT_DATA_QUALITY_RULESET = \"\"\"\r\n    Rules = [\r\n        ColumnCount > 0\r\n    ]\r\n\"\"\"\r\n\r\n# ---------------- Read Source ----------------\r\nsource_dynamic_frame = glueContext.create_dynamic_frame.from_catalog(\r\n    database=\"mtdatabse\",\r\n    table_name=\"product\",\r\n    transformation_ctx=\"source_dynamic_frame\"\r\n)\r\nlogger.info('Source schema:')\r\nsource_dynamic_frame.printSchema()\r\n\r\n# ---------------- ApplyMapping ----------------\r\nmapped_dynamic_frame = ApplyMapping.apply(\r\n    frame=source_dynamic_frame,\r\n    mappings=[\r\n        (\"marketplace\", \"string\", \"new_marketplace\", \"string\"),\r\n        (\"customer_id\", \"long\", \"new_customer_id\", \"long\"),\r\n        (\"product_id\", \"string\", \"new_product_id\", \"string\"),\r\n        (\"seller_id\", \"long\", \"new_seller_id\", \"long\"),\r\n        (\"sell_date\", \"string\", \"new_sell_date\", \"string\"),\r\n        (\"quantity\", \"long\", \"new_quantity\", \"long\"),\r\n        (\"year\", \"string\", \"new_year\", \"string\")\r\n    ],\r\n    transformation_ctx=\"mapped_dynamic_frame\"\r\n)\r\nlogger.info('Mapped schema:')\r\nmapped_dynamic_frame.printSchema()\r\n\r\n# ---------------- Convert to Spark DataFrame ----------------\r\ndf = mapped_dynamic_frame.toDF()\r\n\r\n# Add new column\r\nlogger.info('Adding column \"new_status\" with value \"Active\"')\r\ndf = df.withColumn(\"new_status\", lit(\"Active\"))\r\ndf.show()\r\n\r\n# Create temporary view for SQL\r\ndf.createOrReplaceTempView(\"product_view\")\r\n\r\n# Run SQL aggregation\r\nlogger.info('Running SQL aggregation')\r\nagg_df = spark.sql(\"\"\"\r\n    SELECT new_year, COUNT(new_customer_id) AS cnt, SUM(new_quantity) AS qty\r\n    FROM product_view\r\n    GROUP BY new_year\r\n\"\"\")\r\nagg_df.show()\r\n\r\n# Convert back to DynamicFrame for writing\r\nagg_dynamic_frame = DynamicFrame.fromDF(agg_df, glueContext, \"agg_dynamic_frame\")\r\n\r\n# ---------------- Data Quality Check ----------------\r\nEvaluateDataQuality().process_rows(\r\n    frame=mapped_dynamic_frame,\r\n    ruleset=DEFAULT_DATA_QUALITY_RULESET,\r\n    publishing_options={\r\n        \"dataQualityEvaluationContext\": \"EvaluateDataQuality_node\",\r\n        \"enableDataQualityResultsPublishing\": True\r\n    },\r\n    additional_options={\r\n        \"dataQualityResultsPublishing.strategy\": \"BEST_EFFORT\",\r\n        \"observations.scope\": \"ALL\"\r\n    }\r\n)\r\n\r\n# ---------------- Write Output ----------------\r\nglueContext.write_dynamic_frame.from_options(\r\n    frame=agg_dynamic_frame,\r\n    connection_type=\"s3\",\r\n    format=\"glueparquet\",\r\n    connection_options={\"path\": \"s3://my-glue-etl-project7/output/\", \"partitionKeys\": []},\r\n    format_options={\"compression\": \"snappy\"},\r\n    transformation_ctx=\"s3_target\"\r\n)\r\n\r\n# ---------------- Commit Job ----------------\r\njob.commit()\r\nlogger.info('Glue job completed successfully')\r\n"
}