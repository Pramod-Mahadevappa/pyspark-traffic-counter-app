# PySpark Docker Sample

PySpark traffic counter application that runs inside Docker in local mode using the pyspark package.

How to run the code?

1.  unzip the file into your mac/unix
2.  cd pyspark-traffic-counter-app
3.  make sure docker is installed in your machine if not do install
4.  run the command -->   `docker-compose up --build`

When you run the below docker-compose command, it will build the docker image, run the container, and does the following steps:
1.  format and lint check using ruff tool
2.  run the unit test scripts for all the transform functions
3.  run the app and display the result in the console

# docker-compose up --build