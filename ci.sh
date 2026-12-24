set -e

# Enable BuildKit for faster, parallel docker builds and proper --cache-from support
export DOCKER_BUILDKIT=${DOCKER_BUILDKIT:-1}
export COMPOSE_DOCKER_CLI_BUILD=${COMPOSE_DOCKER_CLI_BUILD:-1}

# Common build arg used to embed cache metadata in pushed images so subsequent
# builds (in this and other runs) can actually reuse layers via --cache-from.
INLINE_CACHE_ARG="--build-arg BUILDKIT_INLINE_CACHE=1"

source "$(dirname "$0")/version.sh"

update_version() {
    local next=${BRANCH_NAME#release-}
    validate_version "$next"
    if [[ $next == "$BUILD_VERSION" ]]; then
        return
    fi

    printf '%s\n' "$next" > VERSION
    git config --local user.name "github-actions[bot]"
    git config --local user.email "41898282+github-actions[bot]@users.noreply.github.com"
    git commit -m "Release Python SDK $next" -- VERSION
    git push --set-upstream origin "$BRANCH_NAME"
    BUILD_VERSION=$next
}

BRANCH_NAME=${BRANCH_NAME-$(git rev-parse --abbrev-ref HEAD)}
echo "Branch: ${BRANCH_NAME}"
if [ -z "${BRANCH_NAME}" ]
then
    echo "This is on a merge branch. Will not continue"
    exit 0
fi

if [[ ${UPDATE_BRANCH:-} == true && $BRANCH_NAME == release-* ]]; then
    update_version
fi
COMMIT_HASH=${COMMIT_HASH-$(git rev-parse HEAD)}
echo "Build version: $BUILD_VERSION"

# Set image extension according to branch
if [ "${BRANCH_NAME}" == 'main' ]
then
    IMAGE_EXTENSION_WITH_VERSION=":${BUILD_VERSION}"
    DEPLOY_SERVER=yes
elif [ "${BRANCH_NAME}" == 'develop' ]
then
    IMAGE_EXTENSION_WITH_VERSION="-develop:${BUILD_VERSION}-${COMMIT_HASH}"
    DEPLOY_SERVER=yes
else
    IMAGE_EXTENSION_WITH_VERSION="-${BRANCH_NAME}:${BUILD_VERSION}"
    DEPLOY_SERVER=no
fi

# Set default repo if repo var is not set
if [ -n ${DOCKER_REPOSITORY+x} ]
then
    DOCKER_REPOSITORY=aperturedata
fi
echo "Repository: ${DOCKER_REPOSITORY}"

# Stage only the client inputs. stack.sh owns the per-project server files.
stage_tests(){
    mkdir -p docker/tests/aperturedata
    mkdir -p qualification
    rm -f "$tests_iid"
    cp -r VERSION aperturedb examples pyproject.toml README.md docker/tests/aperturedata
    mkdir -m 777 -p docker/tests/aperturedata/test/aperturedb
    cp -r test/*.py test/*.sh test/input docker/tests/aperturedata/test
}

build_tests(){
    # The tests run from the local :latest; only the build cache is pushed.
    TESTS_IMAGE=${DOCKER_REPOSITORY}/aperturedb-python-tests:latest
    CACHE_IMAGE=${DOCKER_REPOSITORY}/aperturedb-python-tests:cache
    echo "Building image ${TESTS_IMAGE}"
    docker pull ${CACHE_IMAGE} || true
    docker build ${INLINE_CACHE_ARG} --iidfile "$tests_iid" --build-arg PIP_TRUSTED_HOST=${PIP_TRUSTED_HOST} --build-arg PIP_INDEX_URL=${PIP_INDEX_URL}  -t ${TESTS_IMAGE} --cache-from ${CACHE_IMAGE} -f docker/tests/Dockerfile .
    # Push the cache so --cache-from works across runners and cold starts.
    # Skipped on PR runs (NO_PUSH=true) to avoid polluting the registry with PR images.
    if [ "${NO_PUSH}" != "true" ]
    then
        docker tag "$(cat "$tests_iid")" "${CACHE_IMAGE}"
        docker push ${CACHE_IMAGE}
    fi
}

build_complete(){
    COMPLETE_IMAGE=${DOCKER_REPOSITORY}/aperturedb-python-tests:complete
    mkdir -p docker/complete/aperturedata
    cp -r VERSION aperturedb pyproject.toml README.md LICENSE docker/complete/aperturedata

    echo "Building image ${COMPLETE_IMAGE}"
    docker build --build-arg PIP_TRUSTED_HOST=${PIP_TRUSTED_HOST} --build-arg PIP_INDEX_URL=${PIP_INDEX_URL}  -t ${COMPLETE_IMAGE} --cache-from ${COMPLETE_IMAGE} -f docker/complete/Dockerfile .
}

build_notebook_dependencies_image(){
    DEPS_IMAGE=${DOCKER_REPOSITORY}/aperturedb-notebook:dependencies

    if [ "${PULL_DEPENDENCIES}" != "false" ]
    then
        # Default
        # Build will use cache to speed up the process
        # Runs from github events
        cache_control="--cache-from ${DEPS_IMAGE}"
        docker pull ${DEPS_IMAGE}
    else
        # Build won't use cache to create a fresh image
        # Runs from cron-job
        cache_control="--no-cache"
    fi

    echo "Building image ${DEPS_IMAGE}"
    docker build ${INLINE_CACHE_ARG} --build-arg PIP_TRUSTED_HOST=${PIP_TRUSTED_HOST} --build-arg PIP_INDEX_URL=${PIP_INDEX_URL}  -t ${DEPS_IMAGE} ${cache_control} -f docker/dependencies/Dockerfile .
    if [  "${PUSH_DEPENDENCIES}" != "true" ]
    then
        # Default
        # No need to push
        echo "Not pushing image ${DEPS_IMAGE}"
    else
        # Runs from cron-job
        echo "Pushing image ${DEPS_IMAGE}"
        docker push ${DEPS_IMAGE}
    fi
}

# Develop still builds both notebooks and publishes coverage to ECR.
push_aux_image_to_hub(){
    if [[ $BRANCH_NAME != develop && ${NO_PUSH:-} != true ]]; then
        docker push "$1"
    fi
}

# Build notebook image
build_notebook_image(){
    local suffix=$IMAGE_EXTENSION_WITH_VERSION
    if [[ -n ${NOTEBOOK_TAG:-} ]]; then
        suffix=:$NOTEBOOK_TAG
    fi
    NOTEBOOK_IMAGE=${DOCKER_REPOSITORY}/aperturedb-notebook${suffix}
    mkdir -p docker/notebook/aperturedata
    cp -r VERSION aperturedb pyproject.toml LICENSE README.md docker/notebook/aperturedata
    # Infra moves dev and latest from the versioned images; latest is only a cache here.
    CACHE_IMAGE=${DOCKER_REPOSITORY}/aperturedb-notebook:latest
    CPU_IMAGE=${DOCKER_REPOSITORY}/aperturedb-notebook-cpu${suffix}
    docker pull ${CACHE_IMAGE} || true
    echo "Building image ${NOTEBOOK_IMAGE}"
    docker build ${INLINE_CACHE_ARG} --build-arg PIP_TRUSTED_HOST=${PIP_TRUSTED_HOST} --build-arg PIP_INDEX_URL=${PIP_INDEX_URL}  -t ${NOTEBOOK_IMAGE} --cache-from ${CACHE_IMAGE} -f docker/notebook/Dockerfile .
    docker build -t ${CPU_IMAGE} -f docker/notebook/Dockerfile.cpu .
    push_aux_image_to_hub "$NOTEBOOK_IMAGE"
    push_aux_image_to_hub "$CPU_IMAGE"
}

build_coverage_image(){
    COV_IMAGE=${DOCKER_REPOSITORY}/aperturedb-python-coverage${IMAGE_EXTENSION_WITH_VERSION}
    echo "Building image ${COV_IMAGE}"
    docker build -t ${COV_IMAGE} -f coverage/Dockerfile .
    push_aux_image_to_hub "$COV_IMAGE"
    if [ "${NO_PUSH}" != "true" ]
    then
        ECR_REPO_NAME=aperturedb-python-coverage
        COV_IMAGE=${DOCKER_REPOSITORY}/${ECR_REPO_NAME}${IMAGE_EXTENSION_WITH_VERSION}
        ECR_NAME=${ECR_REPO_NAME}:${BUILD_VERSION}
        push_aws_ecr ${COV_IMAGE} ${ECR_NAME} ${ECR_REPO_NAME}
    fi
}

push_aws_ecr(){
    SRC_IMAGE=${1}
    DST_IMAGE=${2}
    ECR_REPO_NAME=${3}
    REGION=us-west-2
    PREFIX="aperturedata/"
    docker tag ${SRC_IMAGE} \
        684446431133.dkr.ecr.${REGION}.amazonaws.com/${DST_IMAGE}
    docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_DEFAULT_REGION -e AWS_SECRET_ACCESS_KEY amazon/aws-cli ecr get-login-password --region ${REGION} | docker login --username AWS --password-stdin 684446431133.dkr.ecr.${REGION}.amazonaws.com

    docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_DEFAULT_REGION -e AWS_SECRET_ACCESS_KEY amazon/aws-cli ecr create-repository --repository-name ${ECR_REPO_NAME} --region us-west-2  || true

    docker push 684446431133.dkr.ecr.${REGION}.amazonaws.com/${DST_IMAGE}
}

# Run a step in the background and prefix each line it prints with the step's name.
start_job(){
    local name=$1
    shift
    { "$@" 2>&1 | prefix_lines "${name}"; exit "${PIPESTATUS[0]}"; } &
}

prefix_lines(){
    local line
    while IFS= read -r line || [ -n "${line}" ]; do
        printf '[%s] %s\n' "$1" "${line}"
    done
}

# Stop processes and their children, children first.
kill_tree(){
    local pid
    for pid in "$@"; do
        kill_tree $(pgrep -P "${pid}" || true)
        kill "${pid}" 2> /dev/null || true
    done
}

# On an early exit, stop the steps still running and remove the test stack.
stop_test_jobs(){
    kill_tree $(jobs -pr)
    wait || true
    "${REPO_DIR}/test/run_compatibility_container.sh" down || true
}

if [ "${RUN_TESTS}" != "true" ] && [ "${BUILD_DEPENDENCIES}" == "true" ]
then
    build_notebook_dependencies_image
fi

if [ "${RUN_TESTS}" == "true" ]
then
    # BUILD_AUX_IMAGES controls whether we also build the notebook image and the
    # coverage publishing image during a test run. These images are NOT required
    # to execute the test suite (tests run inside aperturedb-python-tests, and
    # the coverage image is just an nginx wrapper around the generated HTML used
    # only when publishing). PR pipelines set BUILD_AUX_IMAGES=false to cut a
    # large amount of work that would otherwise be discarded.
    BUILD_AUX_IMAGES=${BUILD_AUX_IMAGES:-true}

    build_notebook_images(){
        if [[ $BUILD_AUX_IMAGES == true || ${BUILD_DEPENDENCIES:-} == true ]]; then
            build_notebook_dependencies_image
        fi
        if [[ $BUILD_AUX_IMAGES == true ]]; then
            build_notebook_image
        fi
    }

    # The test stack, the test image and the notebook images do not depend on
    # each other, so they start together. The tests wait only for the stack and
    # the test image.
    REPO_DIR=$(pwd)
    tests_iid="$REPO_DIR/qualification/sdk-tests.iid"
    stage_tests
    trap stop_test_jobs EXIT
    start_job stack test/run_compatibility_container.sh up
    stack_job=$!
    start_job tests-image build_tests
    tests_image_job=$!
    start_job notebook build_notebook_images
    notebook_job=$!

    wait "${tests_image_job}"
    wait "${stack_job}"

    # A concurrent runner may have moved the local :latest tag by now.
    tests_image=$(cat "$tests_iid")
    [[ $tests_image =~ ^sha256:[0-9a-f]{64}$ ]]
    pushd "test"
    SDK_TEST_IMAGE="$tests_image" ./run_compatibility_container.sh test
    ./run_compatibility_container.sh down
    if [ "${BUILD_AUX_IMAGES}" == "true" ]
    then
        build_coverage_image
    fi
    rm -rf "./output/"
    popd

    wait "${notebook_job}"
    trap - EXIT
fi


if [ "${BUILD_COMPLETE}" == "true" ]
then
    build_complete
fi