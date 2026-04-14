rootProject.name = "ProductsMicroservice"

includeBuild("../core") {
    dependencySubstitution {
        substitute(module("com.epam.learn.kafka:core")).using(project(":"))
    }
}
