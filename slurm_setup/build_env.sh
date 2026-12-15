#!/bin/bash
# Run on a Linux machine WITH internet (e.g. your Docker machine), NOT on khimera:
#     bash build_env.sh
# Builds the "pids" Python environment (same packages as the Dockerfile + PostgreSQL)
# and packs it into pids-env.tar.gz, which you then copy to khimera.
set -e

# 1) Miniforge (conda) in ~/miniforge3
if [ ! -d ~/miniforge3 ]; then
    wget -O /tmp/miniforge.sh https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-x86_64.sh
    bash /tmp/miniforge.sh -b -p ~/miniforge3
fi
source ~/miniforge3/etc/profile.d/conda.sh

# 2) The "pids" env: the Dockerfile's packages + PostgreSQL 17
conda create -y -n pids python=3.9 postgresql=17 psycopg2 tqdm graphviz cairo conda-pack
conda activate pids
pip install scikit-learn==1.6.1 networkx==3.2.1 xxhash==3.2.0 \
            graphviz==0.20.1 psutil scipy==1.13.1 matplotlib==3.9.4 \
            wandb==0.24.2 chardet==5.2.0 nltk==3.8.1 igraph==0.11.5 \
            cairocffi==1.7.0 wget==3.2
# khimera's GPU (RTX PRO 6000 Blackwell, sm_120) needs PyTorch >= 2.7 built for CUDA 12.8.
# The Dockerfile's torch 2.1.2+cu121 cannot run on it.
pip install torch==2.7.1 torchvision==0.22.1 torchaudio==2.7.1 \
            --index-url https://download.pytorch.org/whl/cu128
pip install torch_geometric==2.6.1
pip install pyg_lib torch_scatter torch_sparse torch_cluster torch_spline_conv \
            --only-binary=pyg_lib,torch_scatter,torch_sparse,torch_cluster,torch_spline_conv \
            -f https://data.pyg.org/whl/torch-2.7.0+cu128.html
pip install gensim==4.4.0 pytz==2024.1 pandas==2.3.3 yacs==0.1.8 transformers==4.39.3
pip install numpy==1.26.4 gdown==5.2.0 umap-learn==0.5.6 flask==3.0.3 setuptools==61.0

# 3) Pack it into one file that can be copied to another machine
conda-pack -n pids -o pids-env.tar.gz --ignore-missing-files
echo "Done. Copy pids-env.tar.gz to your PIDSMaker folder on khimera, e.g.:"
echo "  scp pids-env.tar.gz jresende@khimera:<your PIDSMaker folder>/"



