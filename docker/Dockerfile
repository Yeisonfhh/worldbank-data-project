FROM rocker/r-ver:4.5.3

WORKDIR /app
COPY renv.lock renv.lock
COPY renv/activate.R renv/activate.R
COPY renv/settings.json renv/settings.json
COPY .Rprofile .Rprofile

RUN R -e "install.packages('renv', repos='https://packagemanager.posit.co/cran/latest'); renv::restore(prompt=FALSE)"

COPY . .

VOLUME ["/app/data", "/app/logs", "/app/manifests"]

CMD ["Rscript", "run_pipeline.R"]
