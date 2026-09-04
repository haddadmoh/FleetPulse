pipeline {
    agent any

    environment {
        IMAGE_NAME = "mouhamedhaddad/fleetpulse"
        IMAGE_TAG = "${env.BUILD_NUMBER}"
        JAVA_HOME = "/opt/jdk-23.0.2+7"
        PATH = "${JAVA_HOME}/bin:${env.PATH}"
        KUBECONFIG = "/var/lib/jenkins/.kube/config"
    }

    stages {
        stage('Build') {
            steps {
                sh 'chmod +x mvnw'
                sh './mvnw clean package -DskipTests'
            }
        }

        stage('Docker Build') {
            steps {
                sh "docker build -t ${IMAGE_NAME}:${IMAGE_TAG} ."
            }
        }

        stage('Docker Push') {
            steps {
                withCredentials([usernamePassword(credentialsId: 'dockerhub-credentials', usernameVariable: 'DOCKER_USER', passwordVariable: 'DOCKER_PASS')]) {
                    sh '''
                        echo "$DOCKER_PASS" | docker login \
                            -u "$DOCKER_USER" \
                            --password-stdin
                    '''
                    sh "docker push ${IMAGE_NAME}:${IMAGE_TAG}"
                }
            }
        }

        stage('Deploy to Kubernetes') {
            steps {
                sh """
                    kubectl set image deployment/fleetpulse fleetpulse=${IMAGE_NAME}:${IMAGE_TAG} -n fleetpulse
                    kubectl rollout status deployment/fleetpulse -n fleetpulse --timeout=180s
                """
            }
        }
    }

    post {
        success {
            echo "Pipeline succeeded: ${IMAGE_NAME}:${IMAGE_TAG} deployed."
        }
        failure {
            echo "Pipeline failed."
        }
    }
}