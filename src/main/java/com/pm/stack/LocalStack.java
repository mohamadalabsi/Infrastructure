package com.pm.stack;

import software.amazon.awscdk.*;
import software.amazon.awscdk.services.ec2.*;
import software.amazon.awscdk.services.ec2.InstanceType;
import software.amazon.awscdk.services.ecs.*;
import software.amazon.awscdk.services.ecs.Protocol;
import software.amazon.awscdk.services.ecs.patterns.ApplicationLoadBalancedFargateService;
import software.amazon.awscdk.services.logs.LogGroup;
import software.amazon.awscdk.services.logs.RetentionDays;
import software.amazon.awscdk.services.msk.CfnCluster;
import software.amazon.awscdk.services.rds.*;
import software.amazon.awscdk.services.route53.CfnHealthCheck;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;



public class LocalStack extends Stack {

//    see the architecture diagram to understand the infrastructure we are going to create and how the components are connected together


    //    5       now we create the vpc
    private final Vpc vpc;

//        9  we will create the ecs cluster to run our microservices on it and link it to the vpc
   private final Cluster ecsCluster;

//      anytime the app run it will create a stack and vpc will be added to the stack and create
//      the Databases and the other components and link them together , we we have to put them in
//      the constructor after doing all steps down there
//  1   we have to pass to parent stack class throw constructor
        public LocalStack(final App scope, final String id, final StackProps props) {
            super(scope , id , props);// calling the parent constructor

//           5
            this.vpc =createVpc();


//            6
            DatabaseInstance authServiceDb = createDatabase("AuthServiceDB" , "auth-service-db");
            DatabaseInstance patientServiceDb = createDatabase("PatientServiceDB" , "patient-service-db");


//            7
            CfnHealthCheck authDbHealthCheck = createCfnHealthCheck(authServiceDb ,
                    "AuthServiceDBHealthCheck");
            CfnHealthCheck patientDbHealthCheck = createCfnHealthCheck(patientServiceDb ,
                    "PatientServiceDBHealthCheck");


//            8
            CfnCluster mskCluster = createCfnCluster();

//            9
            this.ecsCluster = createCluster();

//            10  add all the microservices
            FargateService authService = createFargateService("AuthService" , "auth-service"
                    , List.of(4005) , authServiceDb ,
                    Map.of("JWT_SECRET",
                            "YTJiM2M0ZDVlNmY3ZzhoOWkwajFrMmwzbTRuNW82cDdxOHI5czB0MXUydjN3NHg1eTZ6N2E4YjljMGQxZTJm"));

            authService.getNode().addDependency(authDbHealthCheck);
            authService.getNode().addDependency(authServiceDb); // the db start before the service start

            FargateService billingService = createFargateService("BillingService",
                    "billing-service"
                    , List.of(4002, 9001) , null , null);
// there is no db for billing service


            FargateService analyticsService = createFargateService("AnalyticsService" ,
                    "analytics-service"
                    , List.of(4003) , null , null);

           analyticsService.getNode().addDependency(mskCluster);// it has dependency on kafka
            // cluster



            FargateService patientService = createFargateService("PatientService" ,
                    "patient-service"
                    , List.of(4000) , patientServiceDb ,
                    Map.of("BILLING_SERVICE_ADDRESS" , "host.docker.internal"// billing
            // service address is host.docker.internal address and then use the port we defined
            // to send request to the right place
            , "BILLING_SERVICE_GRPC_PORT" , "9001"));

            patientService.getNode().addDependency(patientDbHealthCheck);
            patientService.getNode().addDependency(patientServiceDb);
            patientService.getNode().addDependency(billingService);
            patientService.getNode().addDependency(mskCluster); //we have to make sure it is
            // running before the patient service start


//            11
            createApiGatewayService();


        }


            private Vpc createVpc() {  // 5
//             the scope here is the stack itself
                return Vpc.Builder.create(this , "PatientManagementVPC")
                        .vpcName("PatientManagementVPC")
                        .maxAzs(2) // where in the world our infrastructure will be distributed
                        // to (2 zones in this case)
                        .build();
            }

//            6 now we create the database instance and link it to the vpc (RDS instance)
            private DatabaseInstance createDatabase(String id , String dbName) {
                return DatabaseInstance.Builder.create(this , id)
                        .engine(DatabaseInstanceEngine.postgres(
                                PostgresInstanceEngineProps.builder()
                                        .version(PostgresEngineVersion.VER_16_3).build()

                        ))
                        .vpc(this.vpc)
                        .instanceType(InstanceType.of(InstanceClass.BURSTABLE2,
                                InstanceSize.MICRO))
                        // combination of cpu and storage we want the DB to run on , we can choose from different instance types and sizes based on our needs
                        .allocatedStorage(20) // the amount of storage we want to allocate for our database in GB
                        .credentials(Credentials.fromGeneratedSecret("admin_user")) // this will
                        // generate a random password for the admin user and and apply it to the database instance
                        .databaseName(dbName) // the name of the database we want to create
                        .removalPolicy(RemovalPolicy.DESTROY) // this will ensure that the
                        // database instance is deleted when the stack is destroyed , good for development and testing but be careful when using in production as it will lead to data loss
                        .build();

            }

//            7  Database Health Check
             private CfnHealthCheck createCfnHealthCheck(DatabaseInstance db , String id  ) {
                return  CfnHealthCheck.Builder.create(this , id)
                        .healthCheckConfig(CfnHealthCheck.HealthCheckConfigProperty.builder()
                                .type("TCP")
                                .port(Token.asNumber(db.getDbInstanceEndpointPort()))
                                .ipAddress(db.getDbInstanceEndpointAddress())
                                .requestInterval(30) // the time in seconds between each health check request
                                .failureThreshold(3) // the number of consecutive health check failures required before considering the
                                 .build())
                        .build();

             }


//             8  creating msk cluster for Kafka broker
    private CfnCluster createCfnCluster() { // make sure it is msk cluster
            return  CfnCluster.Builder.create(this , "MskCluster")
                    .clusterName("kafka-cluster")
                    .kafkaVersion("3.5.1")
                    .numberOfBrokerNodes(2) // the number of broker nodes we want in our cluster
        // , it is one because we are using just one
                    .brokerNodeGroupInfo(CfnCluster.BrokerNodeGroupInfoProperty.builder()
                    .instanceType("kafka.m5.large") // the instance type for the broker nodes
                    .clientSubnets(vpc.getPrivateSubnets().stream()
                            .map(ISubnet::getSubnetId)
                            .collect(Collectors.toList()))
                    .brokerAzDistribution("DEFAULT") // how the broker nodes are distributed
        // across availability zones
                    .build())
                    .build();


    }

//    9
    private Cluster createCluster() {
        return Cluster.Builder.create(this , "EcsCluster")
                .vpc(vpc)
                .defaultCloudMapNamespace(CloudMapNamespaceOptions.builder()
                        .name("patient-management.local")
                        .build()) // now this sets up cloud map name space called
        // patient-management.local for service discovery in aws ecs , this will allow our
        // microservices to discover each other and communicate with each other using this domain
//        for example if we have a microservice called auth-service running on ecs and we want to connect to it from another microservice called patient-service we can use the domain name auth-service.patient-management.local to connect to it instead of using the ip address or the load balancer dns name which will make our infrastructure more flexible and easier to manage
                .build();

    }

//    10  creating ecs services
    private FargateService createFargateService(String id , String imageName ,
                                                List <Integer> ports , DatabaseInstance db ,
                                                Map<String , String> additionalEnvVars) {
//       is going to take an image name and start a container from this image name

//         to create an ecs task we need to create an ecs task definition which is a blueprint
//         for a container and it used to specify things like amount of cpu , memory , environment variables and the container image we want to use

        FargateTaskDefinition taskDefinition = FargateTaskDefinition.Builder.create(this , id + "Task")
                .cpu(256) // the amount of cpu we want to allocate for our task
                .memoryLimitMiB(512) // the amount of memory we want to allocate for our task
                .build();


//        now specify the actual container that we want this task to start
        ContainerDefinitionOptions.Builder containerOptions =
                ContainerDefinitionOptions.builder()
                        .image(ContainerImage.fromRegistry(imageName)) // the container image we want to use for our task
                        .portMappings(ports.stream()
                        .map(port -> PortMapping.builder()
                                .containerPort(port)
                                .hostPort(port)
                                .protocol(Protocol.TCP)
                                .build())
                                .toList())
                        .logging(LogDriver.awsLogs(AwsLogDriverProps.builder()
                                .logGroup(LogGroup.Builder.create(this ,id +"LogGroup")
                                        .logGroupName("/ecs/"+ imageName)
                                        .removalPolicy(RemovalPolicy.DESTROY)
                                        .retention(RetentionDays.ONE_DAY)
                                .build())
                                .streamPrefix(imageName) // this will add a prefix to the log stream name in cloud watch logs to make it easier to identify which logs belong to which service
                                .build()));

//       define the env variables for this service that we trying to create
        Map<String , String> envVars = new HashMap<>();
        envVars.put("SPRING_KAFKA_BOOTSTRAP_SERVERS" ,
  "localhost.localstack.cloud:4510 , localhost.localstack.cloud:4511, localhost.localstack" +
          ".cloud:4512" );
//                we are passing in the spring kafka bootstrap servers env variable to this
//                service and it going to have a value of localhost.localstack.cloud:4510
//        these are the three addresses that localstack could setup kafka to be hosted on
//        this means any of the microservices that require access to kafka such as
//        patient-service and analytics-service they will be able to do so because we specified
//        where the kafka bootstrap brokers are



        if (additionalEnvVars != null) {
            envVars.putAll(additionalEnvVars);
        }

        if (db != null) {
            envVars.put("SPRING_DATASOURCE_URL" , "jdbc:postgresql://%s:%s/%s-db".formatted(
                    db.getDbInstanceEndpointAddress() ,
                    db.getDbInstanceEndpointPort() ,
                    imageName
            ));
            envVars.put("SPRING_DATASOURCE_USERNAME" , "admin_user"); // we specified the name erlier when we created the database instance
            envVars.put("SPRING_DATASOURCE_PASSWORD" , db.getSecret().secretValueFromJson("password").toString()); // this will get the password from the secret that was generated
            envVars.put("SPRING_JPA_HIBERNATE_DDL_AUTO" , "update"); // this will allow hibernate to automatically update the database schema based on the entities we have in our code
            envVars.put("SPRING_SQL_INIT_MODE" , "always"); // this will allow spring to run the data.sql and schema.sql files on application startup to initialize the database with some data and create the tables based on our entities
            envVars.put("SPRING_DATASOURCE_HIKARI_INITIALIZATION_FAIL_TIMEOUT" , "600000"); // this will increase the timeout for the database connection initialization to 10 minutes to ensure that our microservices have enough time to connect to the database when they start up and avoid connection timeout issues

        }

        containerOptions.environment(envVars);
        taskDefinition.addContainer(imageName +"Container", containerOptions.build());
//         this is hoe the image is linked to container and the container is linked to the task definition


//          create a farget service to run ecs task

        return FargateService.Builder.create(this, id)
                .cluster(ecsCluster) // this is the ecs cluster we created earlier
                .taskDefinition(taskDefinition) // this is the task definition we just created
                .assignPublicIp(false)
                .serviceName(imageName)
                .build();

    }

//    11    api gateway , it is as the same as fargate service but it is special due to the fact
//    that it is going to be linked to load balancer (also creating it ) which is not in the vpc

//    on instance from this service
    private void createApiGatewayService() {
        FargateTaskDefinition taskDefinition = FargateTaskDefinition.Builder.create(this ,
                        "ApiGatewayTaskDefinition")
                .cpu(256)
                .memoryLimitMiB(512)
                .build();

        ContainerDefinitionOptions containerOptions =
                ContainerDefinitionOptions.builder()
                        .image(ContainerImage.fromRegistry("api-gateway"))
                        .environment(Map.of(
                                "SPRING_PROFILES_ACTIVE" ,"prod"
                                ,"AUTH_SERVICE_URL" , "http://auth-service.internal:4005"
                        ))
                        .portMappings(List.of(4004).stream()
                                .map(port -> PortMapping.builder()
                                        .containerPort(port)
                                        .hostPort(port)
                                        .protocol(Protocol.TCP)
                                        .build())
                                .toList())
                        .logging(LogDriver.awsLogs(AwsLogDriverProps.builder()
                                .logGroup(LogGroup.Builder.create(this ,"ApiGatewayLogGroup")
                                        .logGroupName("/ecs/api-gateway")
                                        .removalPolicy(RemovalPolicy.DESTROY)
                                        .retention(RetentionDays.ONE_DAY)
                                        .build())
                                .streamPrefix("api-gateway")
                                .build()))
                        .build();

        taskDefinition.addContainer("ApiGatewayContainer" , containerOptions);

//       it is different from the one we used before , it will create load balancer
         ApplicationLoadBalancedFargateService apiGateway =
                ApplicationLoadBalancedFargateService.Builder.create(this , "ApiGatewayService")
                        .cluster(ecsCluster)
                        .serviceName("api-gateway")
                        .taskDefinition(taskDefinition)
                        .desiredCount(1)// the number of instances we want to run for this service
                        .healthCheckGracePeriod(Duration.seconds(60))
                        .build();

//         all of this will create an api gateway service with running container and also an
//         application load balancer that provide an entry point to our protected infrastructure
    }



//   2         the entry point to create cloud formation template for out infrastructure
        public static  void main(final String[] args) {

            App app = new App(AppProps.builder().outdir("./cdk.out").build()); // creating new
            // aws cdk app and defining the output

            StackProps props = StackProps.builder()
                    .synthesizer(new BootstraplessSynthesizer())// this convert our code to cloud formation template
                    .build();

//    3        now link the stack to the app , to built our stack anytime the app run
            new LocalStack(app , "LocalStack" , props);
            app.synth();

//    4        now edit configuration file to run this stack and generate cloud formation template
            System.out.println("App synthesizing in progress...");


//            after each step run the app and check the generated cloud formation template in the cdk.out directory to see the changes and understand how the code translates to cloud formation template


//       12     lastly we prepare the images for our microservices , rebuild them

//       13     also the application.yml file in the api gateway we specified the uri but it is
//            just for local development and docker alone but in production it will change , see
//            the file for example
//             in aws the uri would be something like auth-ecs-service-435453532.aws.com
//             and this what we have uri: http://auth-service:4005
//            and depending  on the environment we will have a different
//            configuration file for that environment and thats what will i do in api gateway
//            service see the file in that service for more details

//            14  deploy to localstack , we have to make a bash file
//             the cdk folder describe infrastructure as  json properties
//            after that we will get a message in the terminal after deployment i got
//             lb-811e5c5b.elb.localhost.localstack.cloud and this is the end point localstack
//             created for us when it created application load balancer as well , now test it in
//             api requests but change the http://localhost:4004 to http://lb-811e5c5b.elb.localhost.localstack.cloud:4004
        }
}
