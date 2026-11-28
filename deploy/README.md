# Azure deployment

The deployment uses one Ubuntu Server 24.04 LTS x64 VM with at least 4 GiB RAM, a persistent OS disk, and a public IPv4 address. The selected region and VM size depend on subscription availability. The portal's final review provides the resource price estimate.

The current deployment uses Standard B2als v2 in West US 2. Its public endpoint is [AppPulse](http://apppulse-kafka-yiran.westus2.cloudapp.azure.com/). HTTP reachability is checked by the separate public-deployment workflow; visual rendering and automatic refresh should also be checked in a browser.

`azure-cloud-init.yml` is designed for the VM creation form's **Advanced → Custom data** field. It installs Docker, Compose, Git, and Nginx from Ubuntu packages, checks out the verified application revision, generates a private database password on the VM, and starts the pipeline through systemd.

The dashboard is served through Nginx on HTTP port 80. Streamlit listens only on the VM's loopback interface. Kafka and PostgreSQL remain inside the Docker network. The network security group needs public inbound TCP 80 for grading; public SSH, Kafka, and PostgreSQL ports are unnecessary. Administrative checks can use Azure's Run command feature.

This endpoint contains synthetic demonstration data and no account sign-in. It does not process credentials or personal information. HTTPS can be configured after assigning a DNS name and certificate.

## Verify after creation

Azure provisioning can finish before cloud-init has downloaded images and started the app. The following commands can be run using the VM's **Run command → RunShellScript** control:

```bash
cloud-init status --long
systemctl is-active apppulse.service
cd /opt/apppulse
docker compose ps
curl --fail http://127.0.0.1/_stcore/health
```

Once startup completes, open the public endpoint and observe the event count and charts changing without manual reload. The model needs twelve completed ten-second windows per platform before scoring. The first simulated incident starts around minute three of a producer run.

The live acceptance and dashboard checks can also be run on the VM:

```bash
cd /opt/apppulse
docker compose exec -T dashboard python -m scripts.verify_live --seconds 310
docker compose exec -T dashboard python -m scripts.verify_dashboard
```

## Operations

Application state is stored in named Docker volumes on the VM disk. The systemd service restores the stack after a VM reboot. The source revision is pinned, so restarting the VM does not automatically deploy unrelated repository changes.

VM compute, disks, public IP addresses, and transfer can consume subscription credit. The application should remain running while grading is in progress. After grading, remove the dedicated resource group when the deployment is no longer needed. Deleting its disk also deletes the synthetic event history; stopping a VM alone does not remove disk or IP charges.

No subscription identifiers, private keys, or database passwords belong in this directory.
