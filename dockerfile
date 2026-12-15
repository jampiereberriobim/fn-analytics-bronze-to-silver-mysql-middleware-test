FROM public.ecr.aws/lambda/python:3.13

COPY requirements.txt ${LAMBDA_TASK_ROOT}/

RUN pip install --no-cache-dir --timeout 300 --retries 5 \
    --trusted-host pypi.org \
    --trusted-host files.pythonhosted.org \
    --trusted-host pypi.python.org \
    --no-cache-dir \
    -r requirements.txt \
    --target "${LAMBDA_TASK_ROOT}"

COPY src/ ${LAMBDA_TASK_ROOT}/src/

CMD ["src.handler.lambda_handler"]