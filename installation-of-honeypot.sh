#!/bin/bash

sudo apt update 
sudo apt upgrade 

#Installing the Honeypot
env bash -c "$(curl -sL https://github.com/telekom-security/tpotce/raw/master/install.sh)"