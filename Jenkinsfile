pipeline {
    agent any

    environment {
        // Docker Hub image coordinates.
        IMAGE_REGISTRY = 'moonstone'
        IMAGE_NAME = 'via-realtime-gateway'

        // Credentials IDs configured in Jenkins.
        DOCKER_HUB_CREDENTIALS = 'docker-hub-credentials'

        // Go module proxy for faster, repeatable builds.
        GO111MODULE = 'on'
        GOSUMDB = 'sum.golang.org'
    }

    options {
        buildDiscarder(logRotator(numToKeepStr: '20', artifactNumToKeepStr: '5'))
        timeout(time: 30, unit: 'MINUTES')
        disableConcurrentBuilds()
    }

    stages {
        stage('Checkout') {
            steps {
                script {
                    env.GIT_SHORT_SHA = sh(
                        script: 'git rev-parse --short HEAD',
                        returnStdout: true
                    ).trim()
                    env.GIT_BRANCH_NAME = sh(
                        script: 'git rev-parse --abbrev-ref HEAD',
                        returnStdout: true
                    ).trim()
                    // Use the pushed tag if this build was triggered by a tag.
                    env.IMAGE_TAG = sh(
                        script: '''
                            TAG=$(git describe --tags --exact-match 2>/dev/null || true)
                            if [ -n "$TAG" ]; then
                                echo "$TAG"
                            else
                                echo "${GIT_SHORT_SHA}"
                            fi
                        ''',
                        returnStdout: true
                    ).trim()
                }
                echo "Building image: ${IMAGE_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"
            }
        }

        stage('Build and Test') {
            steps {
                sh 'go version'
                sh 'go mod download'
                // Run only unit tests. Integration tests need a live backend/NATS.
                sh 'go test -race -count=1 ./internal/... ./cmd/...'
                sh 'go build -trimpath -ldflags="-s -w" -o bin/via-realtime-gateway ./cmd/gateway'
            }
        }

        stage('Build Docker Image') {
            steps {
                script {
                    // The Dockerfile is kept in the shared deployment repo.
                    // If deployment files are not checked out alongside this repo,
                    // copy the Dockerfile into this repo or adjust the path.
                    def dockerfilePath = '../deployment/docker/gateway.Dockerfile'
                    def buildContext = '..'

                    // Fallback if the shared deployment folder is missing.
                    if (!fileExists(dockerfilePath)) {
                        error("Dockerfile not found at ${dockerfilePath}. Ensure the deployment repo is checked out next to via-backend.")
                    }

                    dockerImage = docker.build(
                        "${IMAGE_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}",
                        "-f ${dockerfilePath} ${buildContext}"
                    )

                    // Always tag with the Git SHA for traceability.
                    dockerImage.tag("${GIT_SHORT_SHA}")
                }
            }
        }

        stage('Push to Docker Hub') {
            when {
                anyOf {
                    branch 'master'
                    branch 'main'
                    tag '*'
                }
            }
            steps {
                script {
                    docker.withRegistry('', DOCKER_HUB_CREDENTIALS) {
                        dockerImage.push("${IMAGE_TAG}")
                        dockerImage.push("${GIT_SHORT_SHA}")
                    }
                }
            }
        }

        stage('Write Release Manifest') {
            when {
                anyOf {
                    branch 'master'
                    branch 'main'
                    tag '*'
                }
            }
            steps {
                sh """
                    cat > release-manifest.txt <<EOF
image: ${IMAGE_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}
sha: ${GIT_SHORT_SHA}
branch: ${GIT_BRANCH_NAME}
commit: ${env.GIT_COMMIT ?: 'unknown'}
EOF
                """
                archiveArtifacts artifacts: 'release-manifest.txt', allowEmptyArchive: false
            }
        }
    }

    post {
        always {
            cleanWs(deleteDirs: true)
        }
        success {
            echo "Published ${IMAGE_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"
        }
        failure {
            echo "Backend build/push failed for ${env.JOB_NAME} #${env.BUILD_NUMBER}"
        }
    }
}
