FROM rocker/r-ver:4.3.0

WORKDIR /app
COPY . .

RUN R -e "install.packages('renv')"
RUN R -e "install.packages(c('WDI','dplyr'))"

CMD ["Rscript", "pipelines/etl_pipeline.R"]
