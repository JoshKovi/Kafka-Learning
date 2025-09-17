
## Kafka Infrastructure
(Taking notes as I go)

## Start Kafka (vanilla)
In the docker dir

(Runs docker detached from terminal for ease in intellij)
docker compose up -d 

## Shutdown Kafka (vanilla)

(Shuts down the docker container and removes named volumes, -v wipes the named volumes (clean slate))

docker compose down -v

## Docker cmds

Check running status: docker ps

(-f is follow, streams log in real time)
Check kafka logs: docker logs kafka -f

Send logs to a file (windows): docker logs kafka > kafka.log
Send logs to a file (windows) zookeeper logs: docker logs zookeeper > zookeeper.log

Check kafka for connection null issue in log (see vanilla WARN)
Bash in container: docker exec -it kafka bash
Check Socket listening: nc -zv localhost 9092  (linux commands)

Exit bash: exit

Powershell check the container port: Test-NetConnection -ComputerName localhost -Port 9092


## Checking the producer works
- Build Parent Pom and run the kafka container
- Create/Check the container topic exists with (error occurs and ignores if it already exists) (Manual see, KafkaTopicsConfig bean in producer)
docker exec -it kafka kafka-topics --create --topic demo-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
- Console to watch messages
  docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic demo-topic --from-beginning --property print.key=true --property key.separator=" : "
- In different console run this curl
  curl "http://localhost:8080/api/events/test?action=HELLO_WORLD"





