#!/usr/bin/env python3
import aws_cdk as cdk  # ✅ This line is REQUIRED!

from aws_etl_pipeline.aws_etl_pipeline_stack import AwsEtlPipelineStack

app = cdk.App()
AwsEtlPipelineStack(app, "AwsEtlPipelineStack")
app.synth()


